#include "master.h"

#define NUM_ARGS 1

pthread_mutex_t mutex_workers;
pthread_mutex_t mutex_queries;
pthread_mutex_t mutex_clientes;
sem_t sem_planificar;
sem_t sem_aviso_desalojo;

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
		printf("No se pudo crear el config.\n");
		abort();
	}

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
    t_list* lista_queries = list_create();
    t_list* lista_clientes = list_create();

    pthread_mutex_init(&mutex_workers, NULL);
    pthread_mutex_init(&mutex_queries, NULL);
    pthread_mutex_init(&mutex_clientes, NULL);
    sem_init(&sem_planificar, 0, 0);
    sem_init(&sem_aviso_desalojo, 0, 0);

    t_argumentos_planificador* argumentos = malloc(sizeof(t_argumentos_planificador));
    argumentos->algoritmo_planificacion = algoritmo_planificacion;
    argumentos->lista_queries = lista_queries;
    argumentos->lista_workers = lista_workers;
    argumentos->lista_clientes = lista_clientes;
    argumentos->logger = logger;

    pthread_t hilo_planificador;
    pthread_create(&hilo_planificador, NULL, planificador, argumentos);
    pthread_detach(hilo_planificador);

    while (1) {
        pthread_t thread;

        int conexion_cliente = esperar_cliente(conexion_servidor);

        t_conexion* parametros_conexion = malloc(sizeof(t_conexion));
        parametros_conexion->conexion = conexion_cliente;
        parametros_conexion->logger = logger;
        parametros_conexion->lista_workers = lista_workers;
        parametros_conexion->lista_queries = lista_queries;
        parametros_conexion->lista_clientes = lista_clientes;
        parametros_conexion->algoritmo_planificacion = algoritmo_planificacion;
        parametros_conexion->tiempo_aging = tiempo_aging;

        pthread_create(&thread,
                    NULL,
                    (void*) atender_cliente,
                    parametros_conexion);
        pthread_detach(thread);
    }

    pthread_mutex_lock(&mutex_clientes);
    list_destroy_and_destroy_elements(lista_clientes, liberar_cliente);
    pthread_mutex_unlock(&mutex_clientes);

    liberar_listas(lista_queries, lista_workers);

    pthread_mutex_destroy(&mutex_workers);
    pthread_mutex_destroy(&mutex_queries);
    pthread_mutex_destroy(&mutex_clientes);
    sem_destroy(&sem_planificar);
    sem_destroy(&sem_aviso_desalojo);
    terminar_programa(conexion_servidor, logger, config);

    return 0;
}

void* planificador(void* arg) {
    t_argumentos_planificador* argumentos = (t_argumentos_planificador*) arg;
    char* algoritmo_planificacion = argumentos->algoritmo_planificacion;
    t_list* lista_queries = argumentos->lista_queries;
    t_list* lista_workers = argumentos->lista_workers;
    t_list* lista_clientes = argumentos->lista_clientes;
    t_log* logger = argumentos->logger;

    while (1) {
        sem_wait(&sem_planificar);
        log_debug(logger, "## Planificador despierta para re-evaluar asignaciones");

        pthread_mutex_lock(&mutex_queries);
        pthread_mutex_lock(&mutex_workers);
        pthread_mutex_lock(&mutex_clientes);

        t_list* lista_ready = list_filter(lista_queries, esta_ready);
        t_query* query = NULL;
        if (!list_is_empty(lista_ready)) {
            query = list_get(lista_ready, 0);
        }
        list_destroy(lista_ready);

        if (query == NULL) {
            log_debug(logger, "## No hay queries en READY. Planificador vuelve a dormir.");
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_queries);
            continue;
        }

        t_worker* worker = obtener_worker_libre(lista_workers);
        if (worker != NULL) {
            int id_worker = worker->id_worker;

            t_cliente* cliente_w = buscar_cliente_por_worker(lista_clientes, id_worker);

            if (cliente_w != NULL) {
                if (query->estado == READY && worker->id_query == -1) {
                    worker->id_query = query->id;
                    query->estado = EXEC;
                    enviar_query(cliente_w->conexion, *query);
                    log_info(logger, "## Se envía la Query %d al Worker %d", query->id, worker->id_worker);
                } else {
                    log_debug(logger, "## Inconsistencia detectada: query no READY o worker ya ocupado. Reintentando luego.");
                }
            } else {
                log_error(logger, "## Inconsistencia: cliente del worker %d no encontrado", worker->id_worker);
            }

            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_queries);
            continue;
        }

        if (string_equals_ignore_case(algoritmo_planificacion, "PRIORIDADES")) {
            t_query* victima = chequear_victima_prioridad(lista_queries, logger);

            if (victima != NULL) {
                log_debug(logger, "## Planificador desaloja Query %d por prioridad", victima->id);

                t_cliente* cliente_victima = buscar_worker_por_id_query(lista_clientes, victima->id);

                if (cliente_victima) {
                    desalojar_query(cliente_victima, victima, logger, "PRIORIDAD");
                    pthread_mutex_unlock(&mutex_clientes);
                    pthread_mutex_unlock(&mutex_workers);
                    pthread_mutex_unlock(&mutex_queries);
                    continue;
                } else {
                    log_debug(logger, "## Victima encontrada pero no se encontro cliente-worker asociado, vuelvo a esperar.");
                    pthread_mutex_unlock(&mutex_clientes);
                    pthread_mutex_unlock(&mutex_workers);
                    pthread_mutex_unlock(&mutex_queries);
                    continue;
                }
            }
        }

        log_debug(logger, "## No hay worker libre ni víctima. Planificador vuelve a dormir.");

        pthread_mutex_unlock(&mutex_clientes);
        pthread_mutex_unlock(&mutex_workers);
        pthread_mutex_unlock(&mutex_queries);
    }
}

t_worker* obtener_worker_libre(t_list* lista_workers) {
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->id_query == -1)
            return worker;
    }
    return NULL;
}

t_query* chequear_victima_prioridad(t_list* lista_queries, t_log* logger) {
    t_query* candidata = NULL;
    t_query* victima = NULL;

    for (int i = 0; i < list_size(lista_queries); i++) {
        t_query* q = list_get(lista_queries, i);
        if (q->estado == READY) {
            candidata = q;
            break;
        }
    }

    for (int i = 0; i < list_size(lista_queries); i++) {
        t_query* q = list_get(lista_queries, i);

        if (q->estado == EXEC && q->prioridad > candidata->prioridad) {
            if (victima == NULL || q->prioridad > victima->prioridad) {
                victima = q;
            }
        }
    }

    if (victima != NULL) {
        log_debug(logger,
                  "## Victima encontrada: Query %d con prioridad %d (candidata READY: %d con prioridad %d)",
                  victima->id, victima->prioridad,
                  candidata->id, candidata->prioridad);
    }

    return victima;
}

void atender_cliente(void* parametros)
{
    t_conexion* parametros_conexion = (t_conexion*) parametros;
    int conexion_cliente = parametros_conexion->conexion;
    t_log* logger = parametros_conexion->logger;
    t_list* lista_workers = parametros_conexion->lista_workers;
    t_list* lista_queries = parametros_conexion->lista_queries;
    t_list* lista_clientes = parametros_conexion->lista_clientes;
    char* algoritmo_planificacion = parametros_conexion->algoritmo_planificacion;
    int tiempo_aging = parametros_conexion->tiempo_aging;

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
                        atender_query_control(conexion_cliente, handshake, logger, lista_workers, lista_clientes, lista_queries, algoritmo_planificacion, tiempo_aging);
                        break;

                    case MODULO_WORKER:
                        atender_worker(conexion_cliente, handshake, logger, lista_workers, lista_clientes, lista_queries, algoritmo_planificacion, tiempo_aging);
                        break;

                    default:
                        log_warning(logger, "## Se conectó un módulo desconocido (id=%d)", modulo_id);
                        close(conexion_cliente);
                        break;
                }

                list_destroy_and_destroy_elements(handshake, free);
                break;
            
            default:
                log_warning(logger, "## Operacion desconocida: %d", cod_op);
                close(conexion_cliente);
                break;
        }
    }
}

void atender_query_control(int conexion_query_control, t_list* lista, t_log* logger, t_list* lista_workers, t_list* lista_clientes, t_list* lista_queries, char* algoritmo_planificacion, int tiempo_aging)
{
    if (lista == NULL || list_size(lista) < 3) {
        log_error(logger, "## Paquete Query Control inválido: elementos insuficientes. Los elementos recibidos son %d", list_size(lista));
        return;
    }
    
    char* archivo_query = list_get(lista, 1);
    int* prioridad = (int*) list_get(lista, 2);
    
    t_query* query_recibida = malloc(sizeof(t_query));
    query_recibida->archivo_query = strdup(archivo_query);
    query_recibida->prioridad = *prioridad;
    query_recibida->estado = READY;
    query_recibida->program_counter = 0;
    query_recibida->motivo_finalizacion = "";
    
    pthread_mutex_lock(&mutex_queries);
    query_recibida->id = asignar_id_query(lista_queries);

    if(string_equals_ignore_case(algoritmo_planificacion, "FIFO")) {
        list_add(lista_queries, query_recibida);
    } else {
        list_add_sorted(lista_queries, query_recibida, prioridad_mas_alta);
    }
    pthread_mutex_unlock(&mutex_queries);

    int id_query = query_recibida->id;

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_query_control;
    cliente->modulo = MODULO_QUERY_CONTROL;
    cliente->info = query_recibida;

    pthread_mutex_lock(&mutex_clientes);
    list_add(lista_clientes, cliente);
    pthread_mutex_unlock(&mutex_clientes);


    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_workers);
    pthread_mutex_lock(&mutex_clientes);
    
    log_info(logger,
        "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprocesamiento %d",
        query_recibida->archivo_query,
        query_recibida->prioridad,
        query_recibida->id,
        list_size(lista_workers));
    
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_workers);
    pthread_mutex_unlock(&mutex_queries);

    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_clientes);
    
    t_list* lista_ready = list_filter(lista_queries, esta_ready);
    
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_queries);
    log_debug(logger, "## Nivel de multiprogramacion (cantidad de queries en READY): %d", list_size(lista_ready));
    list_destroy(lista_ready);
    
    if (string_equals_ignore_case(algoritmo_planificacion, "PRIORIDADES") && tiempo_aging > 0) {
        log_debug(logger, "## El algoritmo de planificacion es %s, se lanza el hilo de aging con un tiempo de aging de %d ms para la Query %d", algoritmo_planificacion, tiempo_aging, id_query);
        t_argumentos_aging* argumentos = malloc(sizeof(t_argumentos_aging));
        argumentos->query = query_recibida;
        argumentos->tiempo_aging = tiempo_aging;
        argumentos->lista_queries = lista_queries;
        argumentos->logger = logger;
    
        pthread_t hilo_aging;
        pthread_create(&hilo_aging, NULL, aging_query, argumentos);
        pthread_detach(hilo_aging);
    }

    sem_post(&sem_planificar);

    /*pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_clientes);
    t_estado_query estado = query_recibida->estado;
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_queries);
    if (estado == READY) // sem_post(&sem_activar_aging);*/

    char buffer[1];
    int status = recv(conexion_query_control, buffer, sizeof(buffer), 0);

    if (status == 0) {
        pthread_mutex_lock(&mutex_queries);
        pthread_mutex_lock(&mutex_clientes);
        
        t_estado_query estado = query_recibida->estado;
        
        pthread_mutex_unlock(&mutex_clientes);
        pthread_mutex_unlock(&mutex_queries);
        
        if (estado == EXEC) {
            pthread_mutex_lock(&mutex_workers);
            pthread_mutex_lock(&mutex_clientes);
            t_cliente* worker_encontrado = buscar_worker_por_id_query(lista_clientes, id_query);
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_clientes);
            
            if (worker_encontrado != NULL) {
                pthread_mutex_lock(&mutex_queries);
                pthread_mutex_lock(&mutex_workers);
                pthread_mutex_lock(&mutex_clientes);
                
                log_debug(logger, "## Se detecta desconexión del Query Control para la Query %d antes de terminar su ejecucion", id_query);
                query_recibida->motivo_finalizacion = strdup("DESCONEXION");
                desalojar_query(worker_encontrado, query_recibida, logger, query_recibida->motivo_finalizacion);
                
                pthread_mutex_unlock(&mutex_clientes);
                pthread_mutex_unlock(&mutex_workers);
                pthread_mutex_unlock(&mutex_queries);

                pthread_mutex_lock(&mutex_queries);
                pthread_mutex_lock(&mutex_clientes);
                
                query_recibida->estado = EXIT;
                
                pthread_mutex_unlock(&mutex_clientes);
                pthread_mutex_unlock(&mutex_queries);
            }
        } else if (estado == READY) {
            pthread_mutex_lock(&mutex_queries);
            pthread_mutex_lock(&mutex_clientes);
            
            log_debug(logger, "## Se detecta desconexión del Query Control para la Query %d estando en READY", id_query);
            log_debug(logger,
                "## Se finaliza la Query %d (%d) - Motivo: DESCONEXION (estaba en READY)",
                id_query,
                query_recibida->prioridad);
            query_recibida->estado = EXIT;
            
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_queries);
        }

        pthread_mutex_lock(&mutex_queries);
        pthread_mutex_lock(&mutex_workers);
        pthread_mutex_lock(&mutex_clientes);
        
        log_info(logger, "## Se desconecta un Query Control. Se finaliza la Query %d con prioridad %d. Nivel multiprocesamiento %d",
                        id_query, query_recibida->prioridad, list_size(lista_workers));
        
        pthread_mutex_unlock(&mutex_clientes);
        pthread_mutex_unlock(&mutex_workers);
        pthread_mutex_unlock(&mutex_queries);

        pthread_mutex_lock(&mutex_queries);
        pthread_mutex_lock(&mutex_clientes);
        
        t_list* lista_ready = list_filter(lista_queries, esta_ready);
        
        pthread_mutex_unlock(&mutex_clientes);
        pthread_mutex_unlock(&mutex_queries);

        log_debug(logger, "## Nivel de multiprogramacion (cantidad de queries en READY): %d", list_size(lista_ready));
        list_destroy(lista_ready);
        liberar_conexion(conexion_query_control);
    } else if (status == -1) {
        log_error(logger, "## Ocurrio un error desconocido, llego un mensaje de error de Query Control");
        liberar_conexion(conexion_query_control);
    }
}

void* aging_query(void* arg) {
    t_argumentos_aging* argumentos = (t_argumentos_aging*) arg;
    t_query* query = argumentos->query;
    int tiempo_aging = argumentos->tiempo_aging;
    t_list* lista_queries = argumentos->lista_queries;
    t_log* logger = argumentos->logger;

    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_clientes);
    
    int id_query = query->id;
    t_estado_query estado = query->estado;
    log_debug(logger, "## Se lanza el hilo de aging para la Query %d", id_query);
    
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_queries);
    while (estado == READY) {
        // sem_wait(&sem_activar_aging);
        usleep(tiempo_aging*1000);

        pthread_mutex_lock(&mutex_queries);
        pthread_mutex_lock(&mutex_clientes);

        estado = query->estado;

        if (estado == READY) {
            int prioridad_anterior = query->prioridad;
            if (prioridad_anterior > 0) query->prioridad--;
            int nueva_prioridad = query->prioridad;
    
            // list_sort(lista_queries, prioridad_mas_alta);
            reposicionar_por_aging(lista_queries, query);
    
            if (prioridad_anterior != nueva_prioridad) {
                log_info(logger, "## %d Cambio de prioridad: %d - %d",
                        id_query, prioridad_anterior, nueva_prioridad);
                sem_post(&sem_planificar);
                // sem_post(&sem_activar_aging);
            } else {
                log_debug(logger, "## %d No hubo cambio de prioridad: %d",
                        id_query, prioridad_anterior);
                log_debug(logger, "## Se termina el hilo de aging para la Query %d", id_query);
                pthread_mutex_unlock(&mutex_clientes);
                pthread_mutex_unlock(&mutex_queries);
                break;
            }
        } /*else if (estado == EXEC) {
            log_debug(logger, "## La Query %d está en EXEC, el hilo de aging se duerme", id_query);
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_queries);
            // sem_wait(&sem_activar_aging);
            log_debug(logger, "## La Query %d despierta el hilo de aging", id_query);
            pthread_mutex_lock(&mutex_queries);
            pthread_mutex_lock(&mutex_clientes);
            estado = query->estado;
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_queries);
            continue;
        }*/

        estado = query->estado;

        pthread_mutex_unlock(&mutex_clientes);
        pthread_mutex_unlock(&mutex_queries);
    }
    free(argumentos);

    return NULL;
}

t_cliente* buscar_worker_por_id_query(t_list* lista_clientes, int id_query) {
    for (int i = 0; i < list_size(lista_clientes); i++) {
        t_cliente* cliente = list_get(lista_clientes, i);
        if (cliente->modulo == MODULO_WORKER) {
            t_worker* worker_info = (t_worker*) cliente->info;
            if (worker_info->id_query == id_query)
                return cliente;
        }
    }
    return NULL;
}

bool prioridad_mas_alta(void* a, void* b) {
    t_query* q1 = (t_query*) a;
    t_query* q2 = (t_query*) b;

    return q1->prioridad < q2->prioridad;
}

void reposicionar_por_aging(t_list* lista, t_query* q) {
    // lista protegida por mutex por quien llame
    list_remove_element(lista, q); // quito la query actual de la lista

    int pos = 0;
    for (; pos < list_size(lista); pos++) {
        t_query* other = list_get(lista, pos);
        // Mantener a los que tienen misma prioridad delante: 
        // avanzo sobre equals, paro en el primer other con prioridad > q->prioridad
        if (other->prioridad > q->prioridad) break;
    }
    list_add_in_index(lista, pos, q);
}

int asignar_id_query(t_list* lista_queries)
{
    int id_query = list_size(lista_queries);

    return id_query;
}

void desalojar_query(t_cliente* worker, t_query* query, t_log* logger, char* motivo)
{
    enviar_int(DESALOJAR_QUERY, worker->conexion);
    log_debug(logger,
        "## Enviando desalojo de la Query %d al Worker %d",
        query->id,
        ((t_worker*) worker->info)->id_worker);
    query->estado = READY;
    ((t_worker*) worker->info)->id_query = -1;
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_workers);
    pthread_mutex_unlock(&mutex_queries);
    sem_wait(&sem_aviso_desalojo);
    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_workers);
    pthread_mutex_lock(&mutex_clientes);
    log_info(logger,
        "## Se desaloja la Query %d (%d) del Worker %d - Motivo: %s",
        query->id,
        query->prioridad,
        ((t_worker*) worker->info)->id_worker,
        motivo);
    sem_post(&sem_planificar);
}

void atender_worker(int conexion_worker, t_list* lista, t_log* logger, t_list* lista_workers, t_list* lista_clientes, t_list* lista_queries, char* algoritmo_planificacion, int tiempo_aging)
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

    sem_post(&sem_planificar);

    while(1) {
        int cod_op = recibir_operacion(conexion_worker);
        // log_debug(logger, "## Operacion recibida: %d", cod_op);

        if (cod_op == -1) {
            pthread_mutex_lock(&mutex_workers);
            pthread_mutex_lock(&mutex_clientes);
            int id_query = worker->id_query;
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_workers);

            t_query* query_afectada = NULL;

            if(id_query != -1) {
                pthread_mutex_lock(&mutex_queries);
                pthread_mutex_lock(&mutex_workers);
                pthread_mutex_lock(&mutex_clientes);
                
                query_afectada = buscar_query_en_worker(lista_queries, worker);
                
                pthread_mutex_unlock(&mutex_clientes);
                pthread_mutex_unlock(&mutex_workers);
                pthread_mutex_unlock(&mutex_queries);

                if (query_afectada != NULL) {
                    pthread_mutex_lock(&mutex_queries);
                    pthread_mutex_lock(&mutex_clientes);
                    
                    query_afectada->estado = EXIT;
                    query_afectada->motivo_finalizacion = strdup("DESCONEXION");

                    avisar_finalizacion_query(lista_clientes, query_afectada, logger);
                    
                    pthread_mutex_unlock(&mutex_clientes);
                    pthread_mutex_unlock(&mutex_queries);
                }
            }

            pthread_mutex_lock(&mutex_workers);
            pthread_mutex_lock(&mutex_clientes);
            list_remove_element(lista_workers, worker);
            log_info(logger, "## Se desconecta el Worker %d - Se finaliza la Query %d - Cantidad total de Workers: %d",
                        worker->id_worker,
                        worker->id_query,
                        list_size(lista_workers));
            int id_worker = worker->id_worker;
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_workers);

            pthread_mutex_lock(&mutex_workers);
            pthread_mutex_lock(&mutex_clientes);
            t_cliente* cliente_asociado = buscar_cliente_por_worker(lista_clientes, id_worker);
            pthread_mutex_unlock(&mutex_clientes);
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_lock(&mutex_clientes);
            if (cliente_asociado) list_remove_element(lista_clientes, cliente_asociado);
            pthread_mutex_unlock(&mutex_clientes);
            liberar_cliente(cliente_asociado);
            liberar_conexion(conexion_worker);
            break;
        }

        switch (cod_op) {
            case PAQUETE:
                t_list* lista = recibir_paquete(conexion_worker);
                int codigo = *(int*)list_get(lista, 0);
                int id_query = *(int*)list_get(lista, 1);
                t_query* query = buscar_query_id(lista_queries, id_query);
                pthread_mutex_lock(&mutex_workers);
                int id_worker = worker->id_worker;
                pthread_mutex_unlock(&mutex_workers);
                switch (codigo)
                {
                    case MENSAJE_LECTURA:
                        char* contenido = list_get(lista, 2);
                        pthread_mutex_lock(&mutex_queries);
                        pthread_mutex_lock(&mutex_clientes);
                        
                        t_cliente* cliente_qc = buscar_cliente_query(lista_clientes, id_query);
                        enviar_mensaje_lectura_qc(query->archivo_query, contenido, cliente_qc->conexion, logger);
                        
                        pthread_mutex_unlock(&mutex_clientes);
                        pthread_mutex_unlock(&mutex_queries);
                        log_info(logger, "## Se envía un mensaje de lectura de la Query %d en el Worker %d al Query Control",
                                        id_query, id_worker);
                        break;

                    case QUERY_DESALOJADA:
                        sem_post(&sem_aviso_desalojo);
                        pthread_mutex_lock(&mutex_queries);
                        pthread_mutex_lock(&mutex_clientes);
                        query->program_counter = *(int*)list_get(lista, 2);
                        sem_post(&sem_planificar);
                        pthread_mutex_unlock(&mutex_clientes);
                        pthread_mutex_unlock(&mutex_queries);
                        // Se lanza el hilo de aging nuevamente si corresponde
                        t_argumentos_aging* argumentos = malloc(sizeof(t_argumentos_aging));
                        argumentos->query = query;
                        argumentos->tiempo_aging = tiempo_aging;
                        argumentos->lista_queries = lista_queries;
                        argumentos->logger = logger;

                        pthread_t hilo_aging;
                        pthread_create(&hilo_aging, NULL, aging_query, argumentos);
                        pthread_detach(hilo_aging);
                        break;
                    
                    case FIN_QUERY:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "EXITO", logger);
                        break;
                    
                    case ERROR_FILE_INEXISTENTE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR FILE INEXISTENTE", logger);
                        break;

                    case ERROR_TAG_INEXISTENTE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR TAG INEXISTENTE", logger);
                        break;

                    case ERROR_FILE_PREEXISTENTE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR FILE PREEXISTENTE", logger);
                        break;

                    case ERROR_TAG_PREEXISTENTE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR TAG PREEXISTENTE", logger);
                        break;

                    case ERROR_ESPACIO_INSUFICIENTE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR ESPACIO INSUFICIENTE", logger);
                        break;

                    case ERROR_ESCRITURA_NO_PERMITIDA:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR ESCRITURA NO PERMITIDA (ARCHIVO COMMITED)", logger);
                        break;

                    case ERROR_LECTURA_FUERA_LIMITE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR OPERACION LECTURA FUERA DE LIMITE", logger);
                        break;

                    case ERROR_ESCRITURA_FUERA_LIMITE:
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR OPERACION ESCRITURA FUERA DE LIMITE", logger);
                        break;
                    
                    default:
                        log_error(logger, "## Se recibio un mensaje desconocido");
                        finalizar_query(lista_clientes, query, worker, id_worker, id_query, "ERROR DESCONOCIDO", logger);
                        break;
                }
                list_destroy_and_destroy_elements(lista, free);
                break;
        }
    }
}

void finalizar_query(t_list* lista_clientes, t_query* query, t_worker* worker, int id_worker, int id_query, char* motivo_finalizacion, t_log* logger) {
    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_workers);
    pthread_mutex_lock(&mutex_clientes);
    
    query->motivo_finalizacion = strdup(motivo_finalizacion);
    query->estado = EXIT;
    avisar_finalizacion_query(lista_clientes, query, logger);
    if (!string_equals_ignore_case(motivo_finalizacion, "EXITO")) {
        log_debug(logger, "## Se terminó la Query %d en el Worker %d con error: %s", id_query, id_worker, motivo_finalizacion);
    }
    else {
        log_info(logger, "## Se terminó la Query %d en el Worker %d", id_query, id_worker);
    }
    worker->id_query = -1;
    sem_post(&sem_planificar);
    
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_workers);
    pthread_mutex_unlock(&mutex_queries);
}

t_cliente* buscar_cliente_query(t_list* lista_clientes, int id_query)
{
    for (int i = 0; i < list_size(lista_clientes); i++) {
        t_cliente* cliente = list_get(lista_clientes, i);

        if (cliente->modulo == MODULO_QUERY_CONTROL) {
            t_query* query_info = (t_query*) cliente->info;

            if (query_info->id == id_query) {
                return cliente;
            }
        }
    }

    return NULL;
}

void enviar_mensaje_lectura_qc(char* archivo, char* contenido, int conexion, t_log* logger)
{
    t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, archivo, strlen(archivo) + 1);
    agregar_a_paquete(paquete, contenido, strlen(contenido) + 1);

    enviar_paquete(paquete, conexion);
    log_debug(logger, "## Enviando mensaje de lectura de archivo %s al Query Control: %s", archivo, contenido);

    eliminar_paquete(paquete);
}

t_cliente* buscar_cliente_por_worker(t_list* lista_clientes, int id_worker) {
    for (int i = 0; i < list_size(lista_clientes); i++) {
        t_cliente* cliente = list_get(lista_clientes, i);
        if (cliente->modulo == MODULO_WORKER) {
            t_worker* worker_info = (t_worker*) cliente->info;
            if (worker_info->id_worker == id_worker) {
                return cliente;
            }
        }
    }

    return NULL;
}

bool esta_ready(void* elem) {
    t_query* q = (t_query*) elem;
    t_estado_query estado = q->estado;
    return estado == READY;
}

t_query* buscar_query_en_worker(t_list* lista_queries, t_worker* worker)
{
    for (int i = 0; i < list_size(lista_queries); i++) {
        t_query* q = list_get(lista_queries, i);
        if (q->id == worker->id_query) {
            return q;
        }
    }

    return NULL;
}

t_query* buscar_query_id(t_list* lista_queries, int id_query) {
    t_query* resultado = NULL;

    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_clientes);
    
    for (int i = 0; i < list_size(lista_queries); i++) {
        t_query* q = list_get(lista_queries, i);
        if (q->id == id_query) {
            resultado = q;
            break;
        }
    }
    
    pthread_mutex_unlock(&mutex_clientes);
    pthread_mutex_unlock(&mutex_queries);

    return resultado;
}

void avisar_finalizacion_query(t_list* lista_clientes, t_query* query, t_log* logger)
{
    for (int i = 0; i < list_size(lista_clientes); i++) {
        t_cliente* cliente_qc = list_get(lista_clientes, i);
        if (cliente_qc->modulo == MODULO_QUERY_CONTROL) {
            t_query* q_info = (t_query*) cliente_qc->info;
            if (q_info->id == query->id) {
                enviar_mensaje(query->motivo_finalizacion, cliente_qc->conexion);
                log_debug(logger, "## Avisando al Query Control la finalización de la Query %d: %s",
                          query->id,
                          query->motivo_finalizacion);
                break;
            }
        }
    }
}

void enviar_query(int conexion, t_query query_enviar)
{
	t_paquete* paquete = crear_paquete();
    t_operacion op = QUERY_NUEVA;

    agregar_a_paquete(paquete, &op, sizeof(t_operacion));
    agregar_a_paquete(paquete, &(query_enviar.id), sizeof(int));
    agregar_a_paquete(paquete, query_enviar.archivo_query, strlen(query_enviar.archivo_query) + 1);
    agregar_a_paquete(paquete, &(query_enviar.program_counter), sizeof(int));

    enviar_paquete(paquete, conexion);

    eliminar_paquete(paquete);
}

t_query query(int id_query, char* archivo_query, int prioridad) {
    t_query query;
    query.id = id_query;
    query.archivo_query = archivo_query;
    query.prioridad = prioridad;
    query.program_counter = 0;
    query.estado = READY;
    query.motivo_finalizacion = "";
    return query;
}

void liberar_listas(t_list* lista_queries, t_list* lista_workers)
{
    pthread_mutex_lock(&mutex_queries);
    list_destroy(lista_queries);
    pthread_mutex_unlock(&mutex_queries);    

    pthread_mutex_lock(&mutex_workers);
    list_destroy(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
}
