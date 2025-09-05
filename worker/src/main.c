#include "worker.h"

#define NUM_ARGS 2

int main(int argc, char* argv[]) {
    
    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    int conexion_servidor;

    char* archivo_config = argv[1];
    char* id_worker = argv[2];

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

    char puerto_master_str[6];
    sprintf(puerto_master_str, "%d", puerto_master);

    int conexion_master = crear_conexion(ip_master, puerto_master_str);

    enviar_mensaje(id_worker, conexion_master);

    t_list* lista = recibir_paquete(conexion_master);
    int* query_id = list_get(lista, 0);
    char* path_query = list_get(lista, 1);
    
    log_info(logger, "## Query %d: Se recibe la Query. El path de operaciones es: %s", *query_id, path_query);

    list_destroy_and_destroy_elements(lista, free);

    terminar_programa(conexion_servidor, logger, config);
    
    return 0;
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
