#include "worker.h"
#include "memoria/memoria.h"

#define NUM_ARGS 2

pthread_mutex_t mutex_flag_desalojo;
t_list* tablas_paginas_global;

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
    char* full_path_query;

    t_log* logger;
	t_config* config;

    config = iniciar_config(archivo_config);

	if (config == NULL) {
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

    tablas_paginas_global = list_create();

    int conexion_master = crear_conexion(ip_master, puerto_master);

    log_debug(logger, "## Worker %d se conecto con Master", id_worker);

    t_query_id_path query_id_path= handshake_master(conexion_master, MODULO_WORKER, id_worker, logger);

    full_path_query = combinar_path_query(path_queries, query_id_path.path);
    t_list* query_parseada = parsear_query(full_path_query);

    
    // esperar_respuesta_master(conexion_master, logger);

    int conexion_storage = crear_conexion(ip_storage, puerto_storage);

    log_debug(logger, "## Worker %d se conecto con Storage", id_worker);

    int block_size_storage = handshake_storage(conexion_storage, id_worker, logger);


    pthread_mutex_init(&mutex_flag_desalojo, NULL);
    pthread_t hilo_desalojo;

    t_info_desalojo* info_desalojo = malloc(sizeof(t_info_desalojo));
    info_desalojo->flag = 0;
    info_desalojo->conexion = conexion_master;
    info_desalojo->logger = logger;
    pthread_create(&hilo_desalojo, NULL, esperar_mensaje_desalojo, info_desalojo);
    pthread_detach(hilo_desalojo);






    ejecutar_query(query_parseada, conexion_master, conexion_storage, block_size_storage, logger, query_id_path.id /*, program_counter*/);

    liberar_conexion(conexion_master);

    free(query_id_path.id);
    free(query_id_path.path);
    free(full_path_query);
    list_destroy_and_destroy_elements(query_parseada, free);

    terminar_programa(conexion_storage, logger, config);
    
    return 0;
}

t_query_id_path handshake_master(int conexion, t_modulo modulo, int id_worker, t_log* logger)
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

    t_query_id_path query_id_path;

    query_id_path.id = malloc(sizeof(int));
    *(query_id_path.id) = *query_id;

    query_id_path.path = strdup(path_query);

    list_destroy_and_destroy_elements(lista, free);

    return query_id_path;
}

int handshake_storage(int conexion_storage, int id_worker, t_log* logger)
{
    enviar_int(id_worker, conexion_storage);

    int cod_op = recibir_operacion(conexion_storage);

    int block_size = recibir_int(conexion_storage);

    log_debug(logger, "## El tamaño de bloque recibido desde Storage es de %d bytes", block_size);

    return block_size;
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


char* combinar_path_query(char* path_queries, char* path_query){
    char* full_path = malloc(strlen(path_queries) + strlen(path_query) + 1);
    strcpy(full_path, path_queries);
    strcat(full_path, path_query);
    return full_path;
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
    while ((getline(&linea, &len, query)) != -1) {
        linea[strcspn(linea, "\n")] = 0;
        
        char* instruccion = strdup(linea);

        list_add(query_parseada, instruccion);
    }
    free(linea);
    fclose(query);
    return query_parseada;
}

void ejecutar_query(t_list* query_parseada, int conexion_master, int conexion_storage, int block_size_storage, t_log* logger, int* id_query /*, int program_counter*/) {
    int program_counter = 0; // capaz lo saquemos
    int cant_instrucciones = list_size(query_parseada);
    int debe_esperar = 0;
    int ok = 1;

    char* instruccion_completa;
    char* instruccion;
    char* parametros;
    char* espacio;
    char* copia;

    int hay_desalojo;



    while (program_counter < cant_instrucciones) {

        pthread_mutex_lock(&mutex_flag_desalojo);
        hay_desalojo = *flag_desalojo; // revisar dps
        pthread_mutex_unlock(&mutex_flag_desalojo);

        if (hay_desalojo) {
            t_paquete* paquete = crear_paquete();
            t_operacion operacion_desalojar = QUERY_DESALOJADA;
            agregar_a_paquete(paquete, &operacion_desalojar, sizeof(t_operacion));
            agregar_a_paquete(paquete, &program_counter, sizeof(int));
            break;
        }

        instruccion_completa = list_get(query_parseada, program_counter);
        copia = strdup(instruccion_completa);
        espacio = strchr(copia, ' ');

        if (espacio != NULL) {
            *espacio = '\0';
            parametros = espacio + 1;
        } else {
            parametros = NULL;
        }

        instruccion = copia;

        log_debug(logger, "## Query %d: FETCH - Program Counter: %d - %s", *id_query, program_counter, instruccion);

        t_operacion operacion = obtener_operacion_enum(instruccion);
        debe_esperar = ejecutar_instruccion(operacion, parametros, conexion_storage, conexion_master, block_size_storage);

        log_debug(logger, "## Query %d: - Instrucción realizada: %s", *id_query, instruccion);

        if (debe_esperar) {
            ok = esperar_respuesta_storage(conexion_storage);
            if (!ok) {
                printf("Error al ejecutar instrucción %d\n", program_counter);
                free(copia);
                break;
            }
        }

        free(copia);
        program_counter++;



        /*

        if (workerAlojado() ) {

        }
        */
    }
}


int ejecutar_instruccion(t_operacion instruccion, char* parametros, int conexion_storage, int conexion_master, int block_size_storage) {
    int debe_esperar = 0;
    switch (instruccion) {
        case CREAR_ARCHIVO:
            instruccion_create(parametros, conexion_storage);
            debe_esperar = 1;
            break;

        case TRUNCAR_ARCHIVO:
            instruccion_truncate(parametros, conexion_storage, block_size_storage);
            debe_esperar = 1;
            break;

        case ESCRIBIR_BLOQUE:
            break;

        case LEER_BLOQUE: 
            break;
        

        case CREAR_TAG:
            instruccion_tag(parametros, conexion_storage);
            debe_esperar = 1;
            break;

        case COMMIT_TAG:
            instruccion_commit(parametros, conexion_storage);
            debe_esperar = 1;
            break;

        case FLUSH:
            break;

        case ELIMINAR_ARCHIVO:
            instruccion_delete(parametros, conexion_storage);
            debe_esperar = 1;
            break;

        case FIN_QUERY:
            enviar_int(FIN_QUERY, conexion_master);
            break;
    }
    return debe_esperar;
}

// ver que onda con los estados de una query. pueden estar mal???
// en caso de que si, pasar el estado de ejecucion de la query

void instruccion_create(char* parametros, int conexion_storage){
    t_operacion operacion = CREAR_ARCHIVO; 
    char* parametro = strtok(parametros," ");
    t_paquete* paquete = crear_paquete();
    char* nombre_file = strdup(parametros);
    char* tag;
    char* dos_puntos;
    int tamanio = 0;
    parametro = strtok(NULL," ");
    dos_puntos = strchr(parametro, ':');
    *dos_puntos = '\0';
    tag = dos_puntos + 1;
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(tag)+1);
    agregar_a_paquete(paquete, &tamanio, sizeof(int));
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
}

void instruccion_truncate(char* parametros, int conexion_storage, int block_size_storage){
    t_operacion operacion = TRUNCAR_ARCHIVO; 
    int contador_parametros = 0;
    char* parametro = strtok(parametros," ");
    contador_parametros++;
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    int tamanio;
    while(parametro !=NULL && contador_parametros < 3){
        parametro = strtok(NULL," ");
        contador_parametros++;
        dos_puntos = strchr(parametro, ':');

        if (dos_puntos != NULL) {
            *dos_puntos = '\0';
            nombre_file = strdup(parametros);
            tag = dos_puntos + 1;
            agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
            agregar_a_paquete(paquete, tag, strlen(nombre_file)+1);
            
        }
        else {
            tamanio = atoi(parametro);
            if(contador_parametros == 2 && tamanio % block_size_storage == 0){
                agregar_a_paquete(paquete, &tamanio, sizeof(int));
            } else if(contador_parametros != 2){
                agregar_a_paquete(paquete, parametro, strlen(parametro)+1);
            }
        }
    }
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
}

void instruccion_delete(char* parametros, int conexion_storage) {
    t_operacion operacion = ELIMINAR_ARCHIVO; 
    char* parametro = strtok(parametros," ");
    t_paquete* paquete = crear_paquete();
    char* nombre_file = strdup(parametros);
    char* tag;
    char* dos_puntos;
    parametro = strtok(NULL," ");
    dos_puntos = strchr(parametro, ':');
    *dos_puntos = '\0';
    tag = dos_puntos + 1;
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(nombre_file)+1);
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
}

void instruccion_tag(char* parametros, int conexion_storage) {
    t_operacion operacion = CREAR_TAG;
    int contador_parametros = 0;
    char* parametro = strtok(parametros," ");
    contador_parametros++;
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    
    while(parametro!=NULL && contador_parametros < 3){
        parametro = strtok(NULL," ");
        contador_parametros++;
        dos_puntos = strchr(parametro, ':');
        *dos_puntos = '\0';
        nombre_file = strdup(parametros);
        tag = dos_puntos + 1;
        agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
        agregar_a_paquete(paquete, tag, strlen(nombre_file)+1);
    }
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
}

void instruccion_commit(char* parametros, int conexion_storage) {
    t_operacion operacion = COMMIT_TAG; 
    char* parametro = strtok(parametros," ");
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    parametro = strtok(NULL," ");
    dos_puntos = strchr(parametro, ':');
    *dos_puntos = '\0';
    nombre_file = strdup(parametros);
    tag = dos_puntos + 1;
    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(nombre_file)+1);
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
}

int esperar_respuesta_storage(int conexion_storage) {

    int cod_op = recibir_operacion(conexion_storage);

    int respuesta_de_instruccion = 2;
    while(respuesta_de_instruccion == 2) {
        respuesta_de_instruccion = recibir_int(conexion_storage);
    }
    return respuesta_de_instruccion;
}

t_operacion obtener_operacion_enum(char* instruccion) {
    if (strcmp(instruccion, "CREATE") == 0) {
        return CREAR_ARCHIVO;
    } else if (strcmp(instruccion, "TRUNCATE") == 0) {
        return TRUNCAR_ARCHIVO;
    } else if (strcmp(instruccion, "DELETE") == 0) {
        return ELIMINAR_ARCHIVO;
    } else if (strcmp(instruccion, "TAG") == 0) {
        return CREAR_TAG;
    } else if (strcmp(instruccion, "COMMIT") == 0) {
        return COMMIT_TAG;
    } else if (strcmp(instruccion, "WRITE") == 0) {
        return ESCRIBIR_BLOQUE;
    } else if (strcmp(instruccion, "READ") == 0) {
        return LEER_BLOQUE;
    } else if (strcmp(instruccion, "END") == 0) {
        return FIN_QUERY;
    } else {
        printf("Operacion desconocida: %s\n", instruccion);
        return -1;
    }
}

/*
void ejecucion_queries() {
    while (1) {
        recibir mensaje
        switch de mensaje {
            case NUEVA QUERY:
                ejecutar query (... pc = 0)

            case ALOJADO:
                program_counter = mensaje recibido del master
                ejecutar query (... program counter)

            case DESCONEXION:
        }
        
    }
}
*/


void* esperar_mensaje_desalojo(void* arg) {
    t_args_desalojo* args = (t_args_desalojo*) arg;
    int* flag_desalojo = args->flag_desalojo;
    int* conexion_master = args->conexion_master;
    t_log* logger = args -> logger;

    t_operacion operacion = recibir_int(*conexion_master);


        int cod_op = recibir_operacion(conexion_master);
        switch (cod_op) {
            case MENSAJE:
                t_operacion op = recibir_int(*conexion_master);
                if (op == DESALOJAR_QUERY) {
                    pthread_mutex_lock(&mutex_flag_desalojo);
                    *flag_desalojo = 1;
                    pthread_mutex_unlock(&mutex_flag_desalojo);
                    log_debug(logger, "Desalojo recibido - flag activado\n");
                    
                } else if (op == FIN_QUERY_SIN_DESALOJO) {
                    log_debug(logger, "Fin de query sin desalojo");
                    
                } else {
                    log_debug(logger, "Operacion no reconocida");
                }
                break;
            default:
                break;
        }
    
    
    return NULL;
}