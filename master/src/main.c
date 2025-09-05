#include "master.h"

#define NUM_ARGS 1

int main(int argc, char* argv[]) {

    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    char* archivo_config = argv[1];

    int conexion_servidor;
	int puerto_escucha;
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
	puerto_escucha = config_get_int_value(config, "PUERTO_ESCUCHA");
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

    char puerto_str[6];
    sprintf(puerto_str, "%d", puerto_escucha);

    conexion_servidor = iniciar_servidor(puerto_str);

    log_debug(logger, "## Master listo para recibir mensajes de Query Control");

    int conexion_cliente = esperar_cliente(conexion_servidor);

    t_list* lista_workers = list_create();

    t_queue* cola_ready_queries = queue_create();

    atender_cliente(conexion_cliente, logger, lista_workers, cola_ready_queries);

    terminar_programa(conexion_servidor, logger, config);

    return 0;
}

int atender_cliente(int conexion_cliente, t_log* logger, t_list* lista_workers, t_queue* cola_ready_queries)
{
    t_list* lista;
    while (1) {
        int cod_op = recibir_operacion(conexion_cliente);
        switch (cod_op) {
        case MENSAJE:
            char* id_worker = recibir_mensaje(conexion_cliente);
            list_add(lista_workers, id_worker);
            log_info(logger, "## Se conecta el Worker %s - Cantidad total de Workers: %d", id_worker, list_size(lista_workers));
            break;
        case PAQUETE:
            lista = recibir_paquete(conexion_cliente);
            char* archivo_query = list_get(lista, 0);
            int* prioridad = (int*)list_get(lista, 1);

            t_query query_recibida = query(archivo_query, *prioridad);
            queue_push(cola_ready_queries, query_recibida);
            int id_query = asignar_id_query(query_recibida, cola_ready_queries);
            
            log_info(logger, "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprogramación %d",
                            archivo_query, *prioridad, id_query, list_size(lista_workers));

            
            free(archivo_query);
            free(prioridad);
            list_destroy(lista);
            
            return query_recibida;
            break;
        case -1:
            log_info(logger, "## Se desconecta un Query Control. Se finaliza la Query <QUERY_ID> con prioridad <PRIORIDAD>. Nivel multiprogramación <CANTIDAD>");
            return EXIT_FAILURE;
        default:
            log_warning(logger, "## Operacion desconocida. No quieras meter la pata");
            break;
        }
    }
    return EXIT_SUCCESS;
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

void paquete(int conexion, t_query query_enviar)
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

t_query query(char* archivo_query, int prioridad) {
    t_query query;
    query.archivo_query = archivo_query;
    query.prioridad = prioridad;
    return query;
}
