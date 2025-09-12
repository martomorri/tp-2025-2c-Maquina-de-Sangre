#include "worker.h"

#define NUM_ARGS 2

int main(int argc, char* argv[]) {
    
    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    char* archivo_config = argv[1];
    int id_worker = atoi(argv[2]);

    char* ip_master;
    char* puerto_master;
    char* ip_storage;
    char* puerto_storage;
    int tam_memoria;
    int retardo_memoria;
    char* algoritmo_reemplazo;
    char* path_queries;
    t_log_level log_level;
    char* path_query;
    char* full_path_query;
    int program_counter;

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
    puerto_master = config_get_string_value(config, "PUERTO_MASTER");
    ip_storage = config_get_string_value(config, "IP_STORAGE");
    puerto_storage = config_get_string_value(config, "PUERTO_STORAGE");
    tam_memoria = config_get_int_value(config, "TAM_MEMORIA");
    retardo_memoria = config_get_int_value(config, "RETARDO_MEMORIA");
    algoritmo_reemplazo = config_get_string_value(config, "ALGORITMO_REEMPLAZO");
    path_queries = config_get_string_value(config, "PATH_QUERIES");
    log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

    logger = iniciar_logger(log_level, "Worker");

    if (logger == NULL) {
		printf("No se pudo crear el logger.\n");
        config_destroy(config);
		abort();
	}

    log_debug(logger, "## Logger Iniciado");

    int conexion_master = crear_conexion(ip_master, puerto_master);

    log_debug(logger, "## Worker %d se conecto con Master", id_worker);

    path_query = handshake_master(conexion_master, MODULO_WORKER, id_worker, logger);

    full_path_query = combinar_path_query(path_queries, path_query);
    t_list* query_parseada = parsear_query(full_path_query);

    // esperar_respuesta_master(conexion_master, logger);

    int conexion_storage = crear_conexion(ip_storage, puerto_storage);

    log_debug(logger, "## Worker %d se conecto con Storage", id_worker);

    handshake_storage(conexion_storage, id_worker, logger);

    liberar_conexion(conexion_master);
    terminar_programa(conexion_storage, logger, config);
    
    return 0;
}

char* handshake_master(int conexion, t_modulo modulo, int id_worker, t_log* logger)
{
	t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, &(modulo), sizeof(t_modulo));
    agregar_a_paquete(paquete, &(id_worker), sizeof(int));

    enviar_paquete(paquete, conexion);

    log_debug(logger, "## Handshake enviado al Master");

    eliminar_paquete(paquete);

    int cod_op = recibir_operacion(conexion);

    t_list* lista = recibir_paquete(conexion);
    int* query_id = list_get(lista, 0);
    char* path_query = list_get(lista, 1);
    log_info(logger, "## Query %d: Se recibe la Query. El path de operaciones es: %s", *query_id, path_query);

    //list_destroy_and_destroy_elements(lista, free);
    // hay que borrar la lista y el id
    return path_query;
}

void handshake_storage(int conexion_storage, int id_worker, t_log* logger)
{
    enviar_int(id_worker, conexion_storage);

    int cod_op = recibir_operacion(conexion_storage);

    int block_size = recibir_int(conexion_storage);

    log_debug(logger, "## El tamaño de bloque recibido desde Storage es de %d bytes", block_size);
}

/*void esperar_respuesta_master(int conexion_master, t_log* logger)
{
    while (1) {
        int cod_op = recibir_operacion(conexion_master);

        switch (cod_op) {
            case PAQUETE: {
                // Recibo la query enviada por el Master
                t_list* lista = recibir_paquete(conexion_master);
                int* query_id = list_get(lista, 0);
                char* path_query = list_get(lista, 1);

                log_info(logger,
                    "## Query %d: Se recibe la Query. El path de operaciones es: %s",
                    *query_id, path_query);

                // Acá iría la lógica de ejecutar la query
                // ejecutar_query(*query_id, path_query);

                list_destroy_and_destroy_elements(lista, free);
                break;
            }

            case MENSAJE: {
                char* mensaje = recibir_mensaje(conexion_master);
                log_info(logger, "## Mensaje recibido del Master: %s", mensaje);
                free(mensaje);
                break;
            }

            case -1:
                log_error(logger, "## Master se desconectó, finalizando Worker");
                return EXIT_FAILURE;

            default:
                log_warning(logger, "## Operación desconocida recibida de Master");
                break;
        }
    }
}*/


char* combinar_path_query (char* path_queries, char* path_query){
    strcat(path_queries, path_query);
    free(path_query);
}

t_list* parsear_query(char* full_path_query){
    FILE* query = fopen(full_path_query, "r");
    if (!query) {
        perror("Error abriendo archivo de query");
        return NULL;
    }

    t_list* query_parseada = list_create();
    char* linea = NULL;
    size_t len = 0;
    ssize_t read;

    while ((read = getline(&linea, &len, file)) != -1) {
        linea[strcspn(linea, "\n")] = 0; // saca el salto de linea
        char* instruccion = malloc(strlen(linea) + 1);
        strcpy(instruccion, linea);

        list_add(query_parseada, instruccion);
    }
    free(linea);
    fclose(file);
    return query_parseada;
}