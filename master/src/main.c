#include "master.h"

#define NUM_ARGS 1

pthread_mutex_t mutex_workers;
pthread_mutex_t mutex_queries;
pthread_mutex_t mutex_ready_queue;
pthread_mutex_t mutex_clientes;
sem_t sem_ready_queries;

int main(int argc, char* argv[]) {

    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    char* archivo_config = argv[1];

    int conexion_servidor;
	char* puerto_escucha;
	char* algoritmo_planificacion;
    int tiempo_aging;
	t_log_level log_level;

	t_log* logger;
	t_config* config;

    config = iniciar_config(archivo_config);

	if (config == NULL) {
		// ¡No se pudo crear el config!
		// Terminemos el programa
		printf("No se pudo crear el config.\n");
		abort();
	}

	// Usando el config creado previamente, leemos los valores del config
	puerto_escucha = config_get_string_value(config, "PUERTO_ESCUCHA");
	algoritmo_planificacion = config_get_string_value(config, "ALGORITMO_PLANIFICACION");
    tiempo_aging = config_get_int_value(config, "TIEMPO_AGING");
	log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

    logger = iniciar_logger(log_level, "Master");

    if (logger == NULL) {
		printf("No se pudo crear el logger.\n");
        config_destroy(config);
		abort();
	}

    log_debug(logger, "## Logger Iniciado");

    conexion_servidor = iniciar_servidor(puerto_escucha, logger);

    log_debug(logger, "## Master listo para recibir mensajes");

    t_list* lista_workers = list_create();
    t_queue* cola_ready_queries = queue_create();
    t_list* lista_queries = list_create();
    t_list* lista_clientes = list_create();

    pthread_mutex_init(&mutex_workers, NULL);
    pthread_mutex_init(&mutex_queries, NULL);
    pthread_mutex_init(&mutex_ready_queue, NULL);
    pthread_mutex_init(&mutex_clientes, NULL);
    sem_init(&sem_ready_queries, 0, 0);

    while (1) {
        pthread_t thread;

        int conexion_cliente = esperar_cliente(conexion_servidor);

        t_conexion* parametros_conexion = malloc(sizeof(t_conexion));
        parametros_conexion->conexion = conexion_cliente;
        parametros_conexion->logger = logger;
        parametros_conexion->lista_workers = lista_workers;
        parametros_conexion->cola_ready_queries = cola_ready_queries;
        parametros_conexion->lista_queries = lista_queries;
        parametros_conexion->lista_clientes = lista_clientes;
        parametros_conexion->algoritmo_planificacion = algoritmo_planificacion;

        pthread_create(&thread,
                    NULL,
                    (void*) atender_cliente,
                    parametros_conexion);
        pthread_detach(thread);
    }

    pthread_mutex_lock(&mutex_clientes);
    list_destroy_and_destroy_elements(lista_clientes, liberar_cliente);
    pthread_mutex_unlock(&mutex_clientes);

    liberar_listas(lista_queries, cola_ready_queries, lista_workers);

    pthread_mutex_destroy(&mutex_workers);
    pthread_mutex_destroy(&mutex_queries);
    pthread_mutex_destroy(&mutex_ready_queue);
    pthread_mutex_destroy(&mutex_clientes);
    sem_destroy(&sem_ready_queries);
    terminar_programa(conexion_servidor, logger, config);

    return 0;
}

void atender_cliente(void* parametros)
{
    t_conexion* parametros_conexion = (t_conexion*) parametros;
    int conexion_cliente = parametros_conexion->conexion;
    t_log* logger = parametros_conexion->logger;
    t_list* lista_workers = parametros_conexion->lista_workers;
    t_queue* cola_ready_queries = parametros_conexion->cola_ready_queries;
    t_list* lista_queries = parametros_conexion->lista_queries;
    t_list* lista_clientes = parametros_conexion->lista_clientes;
    char* algoritmo_planificacion = parametros_conexion->algoritmo_planificacion;

    while (1) {
        int cod_op = recibir_operacion(conexion_cliente);

        if (cod_op == -1) {
            free(parametros_conexion);
            break;
        }

        switch (cod_op)
        {
            case PAQUETE:
                t_list* handshake = recibir_paquete(conexion_cliente);
                if (handshake == NULL) {
                    log_error(logger, "## Error recibiendo handshake: conexion cerrada o paquete corrupto");
                    close(conexion_cliente);
                    break;
                }

                t_modulo modulo_id = *(t_modulo*) list_get(handshake, 0);

                switch (modulo_id) {
                    case MODULO_QUERY_CONTROL:
                        atender_query_control(conexion_cliente, handshake, logger, cola_ready_queries, lista_workers, lista_clientes, lista_queries, algoritmo_planificacion);
                        break;

                    case MODULO_WORKER:
                        atender_worker(conexion_cliente, handshake, logger, cola_ready_queries, lista_workers, lista_clientes, lista_queries, algoritmo_planificacion);
                        break;

                    default:
                        log_warning(logger, "## Se conectó un módulo desconocido (id=%d)", modulo_id);
                        close(conexion_cliente);
                        break;
                }

                list_destroy_and_destroy_elements(handshake, free);
                break;
            
            default:
                log_warning(logger, "Operacion desconocida: %d", cod_op);
                close(conexion_cliente);
                break;
        }
    }
}

void atender_query_control(int conexion_query_control, t_list* lista, t_log* logger, t_queue* cola_ready_queries, t_list* lista_workers, t_list* lista_clientes, t_list* lista_queries, char* algoritmo_planificacion)
{
    if (lista == NULL || list_size(lista) < 3) {
        log_error(logger, "## Paquete Query Control inválido: elementos insuficientes. Los elementos recibidos son %d",
                            list_size(lista));
        return;
    }
    
    char* archivo_query = list_get(lista, 1);
    int* prioridad = (int*) list_get(lista, 2);

    // reservamos memoria para la query
    t_query* query_recibida = malloc(sizeof(t_query));
    query_recibida->id = asignar_id_query(lista_queries);
    query_recibida->archivo_query = strdup(archivo_query);
    query_recibida->prioridad = *prioridad;
    query_recibida->estado = READY;

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_query_control;
    cliente->modulo = MODULO_QUERY_CONTROL;
    cliente->info = query_recibida;

    pthread_mutex_lock(&mutex_clientes);
    list_add(lista_clientes, cliente);
    pthread_mutex_unlock(&mutex_clientes);

    pthread_mutex_lock(&mutex_queries);
    list_add_sorted(lista_queries, query_recibida, prioridad_mas_alta);
    pthread_mutex_unlock(&mutex_queries);

    if(string_equals_ignore_case(algoritmo_planificacion, "FIFO")) {
        pthread_mutex_lock(&mutex_ready_queue);
        queue_push(cola_ready_queries, query_recibida);
        pthread_mutex_unlock(&mutex_ready_queue);
    } else {
        
    }

    sem_post(&sem_ready_queries);

    pthread_mutex_lock(&mutex_queries);
    log_info(logger,
        "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprogramación %d",
        query_recibida->archivo_query,
        query_recibida->prioridad,
        query_recibida->id,
        list_size(lista_queries));
    pthread_mutex_unlock(&mutex_queries);

    char buffer[1];
    int status = recv(conexion_query_control, buffer, sizeof(buffer), 0);

    if (status == 0) {
        pthread_mutex_lock(&mutex_workers);
        log_info(logger, "## Se desconecta un Query Control. Se finaliza la Query %d con prioridad %d. Nivel multiprocesamiento %d",
                        query_recibida->id, query_recibida->prioridad, list_size(lista_workers));
        pthread_mutex_unlock(&mutex_workers);

        liberar_conexion(conexion_query_control);
        query_recibida->estado = EXIT;
    } else if (status == -1) {
        log_error(logger, "## Ocurrio un error desconocido, llego un mensaje de error de Query Control");
        liberar_conexion(conexion_query_control);
    }

}

bool prioridad_mas_alta(void* a, void* b) {
    t_query* q1 = (t_query*) a;
    t_query* q2 = (t_query*) b;

    // Si q1 tiene menor número de prioridad, va antes.
    return q1->prioridad - q2->prioridad;
}

int asignar_id_query(t_list* lista_queries)
{
    pthread_mutex_lock(&mutex_queries);

    int id_query;

    if (list_is_empty(lista_queries)) id_query = 0;
    else {
        t_query* ultima_query = list_get(lista_queries, list_size(lista_queries)-1);
        id_query = ultima_query->id + 1;
    }

    pthread_mutex_unlock(&mutex_queries);

    return id_query;
}

void atender_worker(int conexion_worker, t_list* lista, t_log* logger, t_queue* cola_ready_queries, t_list* lista_workers, t_list* lista_clientes, t_list* lista_queries, char* algoritmo_planificacion)
{
    if (lista == NULL || list_size(lista) < 2) {
        log_error(logger, "## Handshake Worker inválido");
        return;
    }
    
    int* id_worker = (int*) list_get(lista, 1);

    t_worker* worker = malloc(sizeof(t_worker));
    worker->id_worker = *id_worker;
    worker->id_query = -1;
    
    pthread_mutex_lock(&mutex_workers);
    list_add(lista_workers, worker);
    pthread_mutex_unlock(&mutex_workers);

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_worker;
    cliente->modulo = MODULO_WORKER;
    cliente->info = worker;

    pthread_mutex_lock(&mutex_clientes);
    list_add(lista_clientes, cliente);
    pthread_mutex_unlock(&mutex_clientes);

    pthread_mutex_lock(&mutex_workers);
    log_info(logger, "## Se conecta el Worker %d - Cantidad total de Workers: %d",
                *id_worker, list_size(lista_workers));
    pthread_mutex_unlock(&mutex_workers);

    sem_wait(&sem_ready_queries);

    pthread_mutex_lock(&mutex_ready_queue);
    t_query* query = queue_pop(cola_ready_queries);
    pthread_mutex_unlock(&mutex_ready_queue);

    if (query != NULL) {
        pthread_mutex_lock(&mutex_queries);
        worker->id_query = query->id;
        query->estado = EXEC;
        pthread_mutex_unlock(&mutex_queries);

        respuesta_handshake_worker(conexion_worker, *query);
        log_info(logger, "## Se envía la Query %d al Worker %d", query->id, *id_worker);
    }

    char buffer[1];
    int status = recv(conexion_worker, buffer, sizeof(buffer), 0);

    if (status == 0) {
        pthread_mutex_lock(&mutex_workers);
        list_remove_element(lista_workers, worker);
        log_info(logger, "## Se desconecta el Worker %d - Se finaliza la Query %d - Cantidad total de Workers: %d",
                        worker->id_worker, worker->id_query, list_size(lista_workers));
        pthread_mutex_unlock(&mutex_workers);

        liberar_conexion(conexion_worker);
        query->estado = EXIT;
    } else if (status == -1) {
        log_error(logger, "## Ocurrio un error desconocido, llego un mensaje de error de Worker");
        liberar_conexion(conexion_worker);
    }
}

void respuesta_handshake_worker(int conexion, t_query query_enviar)
{
	t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, &(query_enviar.id), sizeof(int));
    agregar_a_paquete(paquete, query_enviar.archivo_query, strlen(query_enviar.archivo_query) + 1);

    enviar_paquete(paquete, conexion);

    eliminar_paquete(paquete);
}

t_query query(int id_query, char* archivo_query, int prioridad) {
    t_query query;
    query.id = id_query;
    query.archivo_query = archivo_query;
    query.prioridad = prioridad;
    // query.program_counter = 0;
    query.estado = READY;
    return query;
}

void liberar_listas(t_list* lista_queries, t_queue* cola_ready_queries, t_list* lista_workers)
{
    pthread_mutex_lock(&mutex_queries);
    list_destroy(lista_queries);
    pthread_mutex_unlock(&mutex_queries);

    pthread_mutex_lock(&mutex_ready_queue);
    queue_destroy(cola_ready_queries);
    pthread_mutex_unlock(&mutex_ready_queue);

    pthread_mutex_lock(&mutex_workers);
    list_destroy(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
}
