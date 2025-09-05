#include "worker.h"

#define NUM_ARGS 2

int main(int argc, char* argv[]) {
    
    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    int conexion_servidor;

    char* archivo_config = argv[1];
    int id_worker = atoi(argv[2]);

    char* ip_master;
    int puerto_master;
    char* ip_storage;
    int puerto_storage;
    int tam_memoria;
    int retardo_memoria;
    char* algoritmo_reemplazo;
    char* path_queries;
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

    ip_master = config_get_string_value(config, "IP_MASTER");
    puerto_master = config_get_int_value(config, "PUERTO_MASTER");
    ip_storage = config_get_string_value(config, "IP_STORAGE");
    puerto_storage = config_get_int_value(config, "PUERTO_STORAGE");
    tam_memoria = config_get_int_value(config, "TAM_MEMORIA");
    retardo_memoria = config_get_int_value(config, "RETARDO_MEMORIA");
    algoritmo_reemplazo = config_get_string_value(config, "ALGORITMO_REEMPLAZO");
    path_queries = config_get_string_value(config, "PATH_QUERIES");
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
    sprintf(puerto_str, "%d", puerto_master);

    conexion_servidor = iniciar_servidor(puerto_str);

    log_debug(logger, "## Worker listo para recibir mensajes de Master");

    int conexion_master = esperar_cliente(conexion_servidor);

    atender_cliente(conexion_master, logger);

    terminar_programa(conexion_servidor, logger, config);
    
    return 0;
}

int atender_cliente(int conexion_cliente, t_log* logger)
{
    t_list* lista;
    while (1) {
        int cod_op = recibir_operacion(conexion_cliente);
        switch (cod_op) {
        case MENSAJE:
            recibir_mensaje(conexion_cliente);
            break;
        case PAQUETE:
            lista = recibir_paquete(conexion_cliente);
            int* id_query = (int*)list_get(lista, 0);
            char* path_query = list_get(lista, 1);
            log_info(logger, "## Query %d: Se recibe la Query. El path de operaciones es: %s",
                            *id_query, path_query);
            free(id_query);
            free(path_query);
            list_destroy(lista);
            break;
        case -1:
            log_debug(logger, "## Se desconecto el Master. Finalizando el programa");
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
	t_log* nuevo_logger = log_create("worker.log", "Modulo Worker", true, log_level);

	return nuevo_logger;
}

t_config* iniciar_config(char* archivo_config)
{
	t_config* nuevo_config = config_create(archivo_config);

	return nuevo_config;
}

void paquete(int conexion)
{
	// Ahora toca lo divertido!
	char* leido;
	t_paquete* paquete = crear_paquete();

	// ¡No te olvides de liberar las lineas antes de regresar!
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
