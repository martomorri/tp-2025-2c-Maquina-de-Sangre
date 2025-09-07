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

    logger = iniciar_logger(log_level);

    if (logger == NULL) {
		// ¡No se pudo crear el logger!
		// Terminemos el programa
		printf("No se pudo crear el logger.");
		abort();
	}

    log_debug(logger, "## Logger Iniciado");

    conexion_servidor = iniciar_servidor(puerto_escucha, logger);

    log_debug(logger, "## Master listo para recibir mensajes de Query Control");

    int conexion_cliente = esperar_cliente(conexion_servidor);

    t_list* lista_workers = list_create();

    t_queue* cola_ready_queries = queue_create();

    atender_cliente(conexion_cliente, logger, lista_workers, cola_ready_queries);

    terminar_programa(conexion_servidor, logger, config);

    return 0;
}

void atender_cliente(int conexion_cliente, t_log* logger, t_list* lista_workers, t_queue* cola_ready_queries)
{
    while (1) {
        // Primer paquete = handshake
        t_list* handshake = recibir_paquete(conexion_cliente);
        int modulo_id = *(int*) list_get(handshake, 0);

        switch (modulo_id) {
            case MODULO_QUERY_CONTROL:
                atender_query_control(handshake, logger, cola_ready_queries, lista_workers);
                break;

            case MODULO_WORKER:
                atender_worker(conexion_cliente, handshake, logger, cola_ready_queries, lista_workers);
                break;

            default:
                log_warning(logger, "## Se conectó un módulo desconocido (id=%d)", modulo_id);
                close(conexion_cliente);
                break;
        }

        // liberar handshake cuando ya no haga falta
        list_destroy_and_destroy_elements(handshake, free);
    }
}

void atender_query_control(t_list* lista, t_log* logger, t_queue* cola_ready_queries, t_list* lista_workers) {
    char* archivo_query = list_get(lista, 1);
    int* prioridad = (int*) list_get(lista, 2);

    // reservamos memoria para la query
    t_query* query_recibida = malloc(sizeof(t_query));
    query_recibida->id = asignar_id_query(cola_ready_queries);
    query_recibida->archivo_query = strdup(archivo_query);
    query_recibida->prioridad = *prioridad;

    // guardamos en la cola
    queue_push(cola_ready_queries, query_recibida);

    // log obligatorio
    log_info(logger,
        "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprogramación %d",
        query_recibida->archivo_query,
        query_recibida->prioridad,
        query_recibida->id,
        list_size(lista_workers));
}

int asignar_id_query(t_queue* cola_ready_queries)
{
    int id_query;
    if (queue_is_empty(cola_ready_queries)) id_query = 0;
    else {
        t_query* ultima_query = queue_peek(cola_ready_queries);
        id_query = ultima_query->id + 1;
    }

    return id_query;
}

void atender_worker(int conexion_worker, t_list* lista, t_log* logger, t_queue* cola_ready_queries, t_list* lista_workers)
{
    char* id_worker = list_get(lista, 1);

    // copiás el valor en memoria propia para que no dependa del handshake
    int* id_worker_copy = malloc(sizeof(int));
    *id_worker_copy = *id_worker;

    list_add(lista_workers, id_worker_copy);

    log_info(logger, "## Se conecta el Worker %s - Cantidad total de Workers: %d",
                *id_worker_copy, list_size(lista_workers));
    
    t_query* query = queue_pop(cola_ready_queries);
    respuesta_handshake_worker(conexion_worker, *query);
    log_info(logger, "## Se envía la Query %d al Worker %d", query->id, *id_worker_copy);

    liberar_query(query);
}

t_log* iniciar_logger(t_log_level log_level)
{
	t_log* nuevo_logger = log_create("master.log", "Modulo Master", true, log_level);

	return nuevo_logger;
}

t_config* iniciar_config(char* archivo_config)
{
	t_config* nuevo_config = config_create(archivo_config);

	return nuevo_config;
}

void respuesta_handshake_worker(int conexion, t_query query_enviar)
{
	t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, &(query_enviar.id), sizeof(int));
    agregar_a_paquete(paquete, query_enviar.archivo_query, strlen(query_enviar.archivo_query) + 1);

    enviar_paquete(paquete, conexion);

    eliminar_paquete(paquete);
}

void terminar_programa(int conexion, t_log* logger, t_config* config)
{
	/* Y por ultimo, hay que liberar lo que utilizamos (conexion, log y config) 
	  con las funciones de las commons y del TP mencionadas en el enunciado */
	log_destroy(logger);
	config_destroy(config);
	liberar_conexion(conexion);
}

t_query query(int id_query, char* archivo_query, int prioridad) {
    t_query query;
    query.id = id_query;
    query.archivo_query = archivo_query;
    query.prioridad = prioridad;
    return query;
}

void liberar_query(t_query* query)
{
    free(query->id);
    free(query->archivo_query);
    free(query->prioridad);
    free(query);
}
