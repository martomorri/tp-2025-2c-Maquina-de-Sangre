#include "master.h"

#define NUM_ARGS 1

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

    int conexion_cliente = esperar_cliente(conexion_servidor);

    t_list* lista_workers = list_create();

    t_queue* cola_ready_queries = queue_create();
    
    t_list* lista_queries = list_create();

    atender_cliente(conexion_cliente, logger, lista_workers, cola_ready_queries);

    liberar_listas(lista_workers, cola_ready_queries, lista_workers);
    terminar_programa(conexion_servidor, logger, config);

    return 0;
}

void atender_cliente(int conexion_cliente, t_log* logger, t_list* lista_workers, t_queue* cola_ready_queries)
{
    t_list* lista_clientes;
    while (1) {
        t_list* handshake = recibir_paquete(conexion_cliente);
        int modulo_id = *(int*) list_get(handshake, 0);

        switch (modulo_id) {
            case MODULO_QUERY_CONTROL:
                atender_query_control(conexion_cliente, handshake, logger, cola_ready_queries, lista_workers, lista_clientes);
                break;

            case MODULO_WORKER:
                atender_worker(conexion_cliente, handshake, logger, cola_ready_queries, lista_workers, lista_clientes);
                break;

            default:
                log_warning(logger, "## Se conectó un módulo desconocido (id=%d)", modulo_id);
                close(conexion_cliente);
                break;
        }

        list_destroy_and_destroy_elements(handshake, free);
    }

    list_destroy_and_destroy_elements(lista_clientes, liberar_cliente);
}

void atender_query_control(int conexion_query_control, t_list* lista, t_log* logger, t_queue* cola_ready_queries, t_list* lista_workers, t_list* lista_clientes)
{
    char* archivo_query = list_get(lista, 1);
    int* prioridad = (int*) list_get(lista, 2);

    // reservamos memoria para la query
    t_query* query_recibida = malloc(sizeof(t_query));
    query_recibida->id = asignar_id_query(cola_ready_queries);
    query_recibida->archivo_query = strdup(archivo_query);
    query_recibida->prioridad = *prioridad;

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_query_control;
    cliente->modulo = MODULO_QUERY_CONTROL;
    cliente->info = query_recibida;

    // guardamos en la cola
    queue_push(cola_ready_queries, query_recibida);

    // log obligatorio
    log_info(logger,
        "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprogramación %d",
        query_recibida->archivo_query,
        query_recibida->prioridad,
        query_recibida->id,
        list_size(lista_workers));

    char buffer[1];
    int status = recv(conexion_query_control, buffer, sizeof(buffer), 0);

    if (status == 0) {
        log_info(logger, "## Se desconecta un Query Control. Se finaliza la Query %d con prioridad %d. Nivel multiprocesamiento %d",
                        query_recibida->id, query_recibida->prioridad, list_size(lista_workers));

        liberar_conexion(conexion_query_control);
        query_recibida->estado = EXIT;
    } else if (status == -1) {
        // Error de conexión
        log_error(logger, "## Ocurrio un error desconocido, llego un mensaje de error de Query Control");
        liberar_conexion(conexion_query_control);
    }

}

int asignar_id_query(t_list* lista_queries)
{
    int id_query;

    if (list_is_empty(lista_queries)) id_query = 0;
    else {
        t_query* ultima_query = list_get(lista_queries, list_size(lista_queries)-1);
        id_query = ultima_query->id + 1;
    }

    return id_query;
}

void atender_worker(int conexion_worker, t_list* lista, t_log* logger, t_queue* cola_ready_queries, t_list* lista_workers, t_list* lista_clientes)
{
    char* id_worker = list_get(lista, 1);

    int* id_worker_copy = malloc(sizeof(int));
    *id_worker_copy = *id_worker;

    list_add(lista_workers, id_worker_copy);

    t_worker* worker = malloc(sizeof(t_worker));
    worker->id_worker = id_worker_copy;
    worker->id_query = -1;

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_worker;
    cliente->modulo = MODULO_WORKER;
    cliente->info = worker;

    log_info(logger, "## Se conecta el Worker %s - Cantidad total de Workers: %d",
                *id_worker_copy, list_size(lista_workers));
    
    t_query* query = queue_pop(cola_ready_queries);

    worker->id_query = query->id;

    respuesta_handshake_worker(conexion_worker, *query);

    query->estado = EXEC;

    log_info(logger, "## Se envía la Query %d al Worker %d", query->id, *id_worker_copy);

    liberar_query(query);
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
    query.estado = READY;
    return query;
}

void liberar_query(t_query* query)
{
    free(query->id);
    free(query->archivo_query);
    free(query->prioridad);
    free(query->estado);
    free(query);
}

void liberar_worker(t_worker* worker)
{
    free(worker->id_worker);
    free(worker->id_query);
    free(worker);
}

void liberar_cliente(t_cliente* cliente)
{
    liberar_conexion(cliente->conexion);
    free(cliente->modulo);
    free(cliente->info);
    free(cliente);
}

void liberar_listas(t_list* lista_queries, t_queue* cola_ready_queries, t_list* lista_workers)
{
    list_destroy_and_destroy_elements(lista_queries, liberar_query);
    queue_destroy_and_destroy_elements(cola_ready_queries, liberar_query);
    list_destroy_and_destroy_elements(lista_workers, liberar_worker);
}
