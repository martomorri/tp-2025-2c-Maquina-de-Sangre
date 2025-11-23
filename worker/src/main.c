#include "worker.h"
#include "memoria/memoria.h"

#define NUM_ARGS 2

pthread_mutex_t mutex_flag_desalojo;
sem_t query_nueva;
sem_t esta_libre;
int* flag_desalojo;
t_query_id_path* query;

int main(int argc, char* argv[]) {
    flag_desalojo = malloc(sizeof(int));
    *flag_desalojo = 0;
    query = malloc(sizeof(t_query_id_path));
    query->path = NULL;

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

    int conexion_master = crear_conexion(ip_master, puerto_master);

    log_debug(logger, "## Worker %d se conecto con Master", id_worker);

    sem_init(&query_nueva, 0, 0);
    sem_init(&esta_libre, 0, 1);

    sem_wait(&esta_libre);
    handshake_master(conexion_master, MODULO_WORKER, id_worker, logger);

    // printf("Path queries: %s, path de la query: %s\n", path_queries, query->path);
    full_path_query = combinar_path_query(path_queries, query->path);
    t_list* query_parseada = parsear_query(full_path_query);

    int conexion_storage = crear_conexion(ip_storage, puerto_storage);

    log_debug(logger, "## Worker %d se conecto con Storage", id_worker);

    int block_size_storage = handshake_storage(conexion_storage, id_worker, logger);

    log_debug(logger, "## Se inicia la memoria interna en el Worker %d: Tamaño de memoria = %d; Tamaño de bloque = %d", id_worker, tam_memoria, block_size_storage);
    t_list* marcos = iniciar_memoria(tam_memoria, block_size_storage, logger);
    t_list* tablas_paginas = list_create();
    t_puntero* puntero = malloc(sizeof(t_puntero));
    puntero->id_marco = 0;
    pthread_mutex_init(&mutex_flag_desalojo, NULL);
    pthread_t hilo_desalojo;

    t_args_mensajes_master* info_desalojo = malloc(sizeof(t_args_mensajes_master));
    info_desalojo->conexion_master = conexion_master;
    info_desalojo->logger = logger;

    pthread_create(&hilo_desalojo, NULL, esperar_mensaje_master, info_desalojo);
    pthread_detach(hilo_desalojo);
    log_debug(logger, "## Hilo creado para esperar mensajes del Master");
    
    ejecutar_query(query_parseada, conexion_master, conexion_storage, block_size_storage, logger, &(query->id), query->program_counter, tablas_paginas, marcos, retardo_memoria, algoritmo_reemplazo, puntero, tam_memoria);

    free(full_path_query);
    list_destroy_and_destroy_elements(query_parseada, free);
    
    recibir_queries(conexion_master, path_queries, conexion_storage, block_size_storage, logger, tablas_paginas, marcos, retardo_memoria, algoritmo_reemplazo, puntero, tam_memoria);
    
    liberar_conexion(conexion_master);
    
    list_destroy_and_destroy_elements(marcos, free);
    list_destroy_and_destroy_elements(tablas_paginas, free);
    
    terminar_programa(conexion_storage, logger, config);
    free(flag_desalojo);
    free(query->path);
    free(query);
    sem_destroy(&query_nueva);
    sem_destroy(&esta_libre);
    
    return 0;
}

void handshake_master(int conexion, t_modulo modulo, int id_worker, t_log* logger)
{
	t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, &(modulo), sizeof(t_modulo));
    agregar_a_paquete(paquete, &(id_worker), sizeof(int));

    enviar_paquete(paquete, conexion);

    log_debug(logger, "## Handshake enviado al Master");

    eliminar_paquete(paquete);

    int cod_op = recibir_operacion(conexion);

    if(cod_op == -1) {
        log_error(logger, "## Master desconectado durante el handshake. No se recibio la operacion.");
        abort();
    }

    t_list* lista = recibir_paquete(conexion);
    int query_id = *(int*)list_get(lista, 1);
    char* path_query = list_get(lista, 2);
    int program_counter = *(int*)list_get(lista, 3);
    log_info(logger, "## Query %d: Se recibe la Query. El path de operaciones es: %s", query_id, path_query);

    query->id = query_id;
    query->program_counter = program_counter;
    if (query->path != NULL) free(query->path);
    query->path = strdup(path_query);

    list_destroy_and_destroy_elements(lista, free);
}

int handshake_storage(int conexion_storage, int id_worker, t_log* logger)
{
    enviar_int(id_worker, conexion_storage);

    int cod_op = recibir_operacion(conexion_storage);

    if(cod_op == -1) {
        log_error(logger, "## Storage desconectado durante el handshake. No se recibio la operacion.");
        abort();
    }

    int block_size = recibir_int(conexion_storage);

    log_debug(logger, "## El tamaño de bloque recibido desde Storage es de %d bytes", block_size);

    return block_size;
}

char* combinar_path_query(char* path_queries, char* path_query){
    char* full_path = malloc(strlen(path_queries) + strlen(path_query) + 2);
    sprintf(full_path, "%s/%s", path_queries, path_query);
    return full_path;
}

t_list* parsear_query(char* full_path_query){
    FILE* query = fopen(full_path_query, "r");
    if (!query) {
        perror("Error abriendo archivo de query"); // Traten de usar el logger para todo, asi esta todo unificado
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

void ejecutar_query(t_list* query_parseada, int conexion_master, int conexion_storage, int block_size_storage, t_log* logger, int* id_query, int program_counter, t_list* tablas_paginas, t_list* marcos, int retardo_memoria, char* algoritmo, t_puntero* puntero, int tamanio_memoria) {
    int cant_instrucciones = list_size(query_parseada);
    log_debug(logger, "## Comienza a ejecutarse la query %d con %d instrucciones", *id_query, cant_instrucciones);
    t_respuesta_operacion respuesta_operacion;

    char* instruccion_completa;
    char* instruccion;
    char* parametros;
    char* espacio;
    char* copia;

    int hay_desalojo = 0;

    while (program_counter < cant_instrucciones) {
        pthread_mutex_lock(&mutex_flag_desalojo);
        hay_desalojo = *flag_desalojo;
        pthread_mutex_unlock(&mutex_flag_desalojo);

        if (hay_desalojo) {
            log_debug(logger, "## Se recibio un desalojo de la query %d", *id_query);
            t_tabla_paginas* tabla_paginas;
            for(int i=0; i < list_size(tablas_paginas); i++) {
                tabla_paginas = list_get(tablas_paginas, i);
                flushear_filetag(marcos, tabla_paginas, conexion_storage, block_size_storage, *id_query, logger);
                log_debug(logger, "## Se flushean todos los File:Tags de la query %d previo a su desalojo", *id_query);
            }
            t_paquete* paquete = crear_paquete();
            t_operacion operacion_desalojar = QUERY_DESALOJADA;
            agregar_a_paquete(paquete, &operacion_desalojar, sizeof(t_operacion));
            agregar_a_paquete(paquete, id_query, sizeof(int));
            agregar_a_paquete(paquete, &program_counter, sizeof(int));
            enviar_paquete(paquete, conexion_master);
            eliminar_paquete(paquete);
            log_info(logger, "## Query %d: Desalojada por pedido del Master", *id_query);
            pthread_mutex_lock(&mutex_flag_desalojo);
            *flag_desalojo = 0;
            pthread_mutex_unlock(&mutex_flag_desalojo);
            break;
        } else {
            instruccion_completa = list_get(query_parseada, program_counter);
            log_debug(logger, "## Instruccion completa a ejecutar: %s", instruccion_completa);
            copia = strdup(instruccion_completa);
            espacio = strchr(copia, ' ');

            if (espacio != NULL) {
                *espacio = '\0';
                parametros = espacio + 1;
            } else {
                parametros = NULL;
            }

            instruccion = copia;

            log_info(logger, "## Query %d: FETCH - Program Counter: %d - %s", *id_query, program_counter, instruccion);

            t_operacion operacion = obtener_operacion_enum(instruccion, logger);
            respuesta_operacion = ejecutar_instruccion(operacion, parametros, conexion_storage, conexion_master, block_size_storage, tablas_paginas, marcos, retardo_memoria, algoritmo, puntero, logger, *id_query, tamanio_memoria);

            log_info(logger, "## Query %d: - Instrucción realizada: %s", *id_query, instruccion);

            if (respuesta_operacion != OPERACION_OK) {
                log_error(logger, "## Error al ejecutar instrucción %d", program_counter);
                t_paquete* paquete = crear_paquete();
                agregar_a_paquete(paquete, &respuesta_operacion, sizeof(t_respuesta_operacion));
                agregar_a_paquete(paquete, id_query, sizeof(int));
                enviar_paquete(paquete, conexion_master);
                eliminar_paquete(paquete);
                free(copia);
                break;
            }

            free(copia);
            program_counter++;
        }
    }
}

t_respuesta_operacion ejecutar_instruccion(t_operacion instruccion, char* parametros, int conexion_storage, int conexion_master, int block_size_storage, t_list* tablas_paginas, t_list* marcos, int retardo_memoria, char* algoritmo, t_puntero* puntero, t_log* logger, int query_id, int tamanio_memoria) {
    t_respuesta_operacion respuesta_operacion = OPERACION_OK;
    switch (instruccion) {
        case CREAR_ARCHIVO:
            instruccion_create(parametros, conexion_storage, logger, query_id);
            respuesta_operacion = esperar_respuesta_storage(conexion_storage, logger);
            break;

        case TRUNCAR_ARCHIVO:
            instruccion_truncate(parametros, conexion_storage, block_size_storage, logger, query_id);
            respuesta_operacion = esperar_respuesta_storage(conexion_storage, logger);
            break;

        case ESCRIBIR_BLOQUE:
            respuesta_operacion = instruccion_write(parametros, conexion_storage, tablas_paginas, marcos, block_size_storage, retardo_memoria, algoritmo, tamanio_memoria, puntero, logger, query_id);
            break;

        case LEER_BLOQUE:
            respuesta_operacion = instruccion_read(parametros, conexion_storage, conexion_master, tablas_paginas, marcos, block_size_storage, retardo_memoria, algoritmo, tamanio_memoria, puntero, logger, query_id);
            break;
        

        case CREAR_TAG:
            instruccion_tag(parametros, conexion_storage, logger, query_id);
            respuesta_operacion = esperar_respuesta_storage(conexion_storage, logger);
            break;

        case COMMIT_TAG:
            instruccion_commit(parametros, conexion_storage, marcos, tablas_paginas, block_size_storage, query_id, logger);
            respuesta_operacion = esperar_respuesta_storage(conexion_storage, logger);
            break;

        case FLUSH:
            respuesta_operacion = instruccion_flush(parametros, conexion_storage, tablas_paginas, marcos, block_size_storage, logger, query_id);
            break;

        case ELIMINAR_ARCHIVO:
            instruccion_delete(parametros, conexion_storage, logger, query_id);
            respuesta_operacion = esperar_respuesta_storage(conexion_storage, logger);
            break;

        case FIN_QUERY:
            t_paquete* paquete = crear_paquete();
            t_operacion op = FIN_QUERY;
            agregar_a_paquete(paquete, &op, sizeof(t_operacion));
            agregar_a_paquete(paquete, &query_id, sizeof(int));
            enviar_paquete(paquete, conexion_master);
            eliminar_paquete(paquete);
            break;

        default:
            log_warning(logger, "## Operacion no reconocida: %d", instruccion);
            break;
    }
    return respuesta_operacion;
}

void instruccion_create(char* parametros, int conexion_storage, t_log* logger, int id_query) {
    t_operacion operacion = CREAR_ARCHIVO; 
    t_paquete* paquete = crear_paquete();
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    dos_puntos = strchr(parametros, ':');
    *dos_puntos = '\0';
    nombre_file = strdup(parametros);
    tag = strdup(dos_puntos + 1);
    agregar_a_paquete(paquete, &operacion, sizeof(int));
    agregar_a_paquete(paquete, &id_query, sizeof(int));
    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(tag)+1);
    enviar_paquete(paquete, conexion_storage);
    log_debug(logger, "## Se envia un mensaje al Storage para crear el File:Tag %s:%s", nombre_file, tag);
    eliminar_paquete(paquete);
    free(nombre_file);
    free(tag);
}

void instruccion_truncate(char* parametros, int conexion_storage, int block_size_storage, t_log* logger, int id_query) {
    t_operacion operacion = TRUNCAR_ARCHIVO; 
    int contador_parametros = 0;
    char* parametro = strtok(parametros," ");
    contador_parametros++;
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, &id_query, sizeof(int));
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    int tamanio;
    parametro = strtok(NULL," ");
    while(parametro !=NULL && contador_parametros < 3){
        contador_parametros++;
        dos_puntos = strchr(parametros, ':');

        if (dos_puntos != NULL) {
            *dos_puntos = '\0';
            nombre_file = strdup(parametros);
            tag = strdup(dos_puntos + 1);
            agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
            agregar_a_paquete(paquete, tag, strlen(tag)+1);
        }
        else {
            tamanio = atoi(parametro);
            if (contador_parametros == 3 && tamanio % block_size_storage == 0) {
                agregar_a_paquete(paquete, &tamanio, sizeof(int));
            } else {
                log_error(logger, "## El tamaño a truncar no es multiplo del tamaño de bloque");
                abort();
            }
        }
    }
    enviar_paquete(paquete, conexion_storage);
    log_debug(logger, "## Se envia a Storage un mensaje para truncar el File:Tag %s:%s a %d bytes", nombre_file, tag, tamanio);
    eliminar_paquete(paquete);
    free(nombre_file);
    free(tag);
}

void instruccion_delete(char* parametros, int conexion_storage, t_log* logger, int id_query) {
    t_operacion operacion = ELIMINAR_ARCHIVO;
    t_paquete* paquete = crear_paquete();
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    dos_puntos = strchr(parametros, ':');
    *dos_puntos = '\0';
    nombre_file = strdup(parametros);
    tag = strdup(dos_puntos + 1);
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, &id_query, sizeof(int));
    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(tag)+1);
    enviar_paquete(paquete, conexion_storage);
    log_debug(logger, "## Se envia a Storage un mensaje para borrar el Tag %s del File %s", tag, nombre_file);
    eliminar_paquete(paquete);
    free(nombre_file);
    free(tag);
}

void instruccion_tag(char* parametros, int conexion_storage, t_log* logger, int id_query) {
    t_operacion operacion = CREAR_TAG;
    t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, &id_query, sizeof(int));

    char* token = strtok(parametros, " ");

    char *file_origen = NULL, *tag_origen = NULL;
    char *file_destino = NULL, *tag_destino = NULL;

    int contador = 0;

    while (token != NULL && contador < 2) {

        char* dos_puntos = strchr(token, ':');
        *dos_puntos = '\0';

        char* file = strdup(token);
        char* tag  = strdup(dos_puntos + 1);

        agregar_a_paquete(paquete, file, strlen(file) + 1);
        agregar_a_paquete(paquete, tag, strlen(tag) + 1);

        if (contador == 0) {
            file_origen = strdup(file);
            tag_origen  = strdup(tag);
        } else {
            file_destino = strdup(file);
            tag_destino  = strdup(tag);
        }

        free(file);
        free(tag);

        token = strtok(NULL, " ");
        contador++;
    }

    log_debug(logger, "## Se envia un mensaje a Storage para crear el Tag %s:%s desde %s:%s", file_destino, tag_destino, file_origen, tag_origen);

    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);

    free(file_origen);
    free(tag_origen);
    free(file_destino);
    free(tag_destino);
}

void instruccion_commit(char* parametros, int conexion_storage, t_list* marcos, t_list* tablas_paginas, int tamanio_pagina, int query_id, t_log* logger) {
    t_operacion operacion = COMMIT_TAG; 
    char* parametro = strtok(parametros," ");
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, &query_id, sizeof(int));
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    dos_puntos = strchr(parametro, ':');
    *dos_puntos = '\0';
    nombre_file = strdup(parametros);
    tag = strdup(dos_puntos + 1);

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas, logger);
    t_respuesta_operacion respuesta = flushear_filetag(marcos, tabla_paginas, conexion_storage, tamanio_pagina, query_id, logger);
    if(respuesta != OPERACION_OK) {
        log_error(logger, "## Error al flushear el File:Tag %s:%s antes de commitearlo", nombre_file, tag);
        free(nombre_file);
        free(tag);
        eliminar_paquete(paquete);
        return;
    }
    log_debug(logger, "## Se flushea el File:Tag %s:%s antes de commitearlo", nombre_file, tag);
    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(tag)+1);
    enviar_paquete(paquete, conexion_storage);
    log_debug(logger, "## Se envia un mensaje a Storage para commitear el File:Tag %s:%s", nombre_file, tag);
    eliminar_paquete(paquete);
    free(nombre_file);
    free(tag);
}

t_respuesta_operacion esperar_respuesta_storage(int conexion_storage, t_log* logger) {

    int cod_op = recibir_operacion(conexion_storage);
    // log_debug(logger, "## Operacion recibida: %d", cod_op);
    if (cod_op == -1) {
        log_error(logger, "## Storage desconectado durante la espera de respuesta.");
        abort();
    }

    t_respuesta_operacion respuesta_de_instruccion = recibir_int(conexion_storage);
    log_debug(logger, "## Storage envio la respuesta con codigo %d luego de la operacion", respuesta_de_instruccion);
    return respuesta_de_instruccion;
}

t_operacion obtener_operacion_enum(char* instruccion, t_log* logger) {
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
    } else if (strcmp(instruccion, "FLUSH") == 0) {
        return FLUSH;
    } else if (strcmp(instruccion, "END") == 0) {
        return FIN_QUERY;
    } else {
        log_warning(logger, "## Operacion desconocida: %s", instruccion);
        return -1;
    }
}

void* esperar_mensaje_master(void* arg) {
    t_args_mensajes_master* args = (t_args_mensajes_master*) arg;
    int conexion_master = args->conexion_master;
    t_log* logger = args->logger;

    while(1) {
        int cod_op = recibir_operacion(conexion_master);

        if (cod_op == -1) {
            log_error(logger, "## Master desconectado durante la espera de mensajes.");
            abort();
        }

        t_operacion op;
        switch (cod_op) {
            case MENSAJE:
                op = recibir_int(conexion_master);
                switch (op) {
                    case DESALOJAR_QUERY:
                        pthread_mutex_lock(&mutex_flag_desalojo);
                        *flag_desalojo = 1;
                        pthread_mutex_unlock(&mutex_flag_desalojo);
                        log_debug(logger, "## Se activa el correspondiente flag para avisar al proceso principal del desalojo");
                        break;
    
                    default:
                        log_warning(logger, "## Operacion desconocida");
                        break;
                }
                break;

            case PAQUETE:
                t_list* paquete_recibido = recibir_paquete(conexion_master);
                op = *(t_operacion*)list_get(paquete_recibido, 0);
                //log_debug(logger, "## Operacion recibida en paquete: %d", op);
                switch (op) {
                    case QUERY_NUEVA:
                        sem_wait(&esta_libre);
                        int query_id = *(int*)list_get(paquete_recibido, 1);
                        char* path_query = list_get(paquete_recibido, 2);
                        int program_counter = *(int*)list_get(paquete_recibido, 3);
                        query->id = query_id;
                        query->program_counter = program_counter;
                        if (query->path != NULL) {
                            free(query->path);
                        }
                        query->path = strdup(path_query);
                        log_debug(logger, "## Nueva query recibida");
                        sem_post(&query_nueva);
                        break;

                    default:
                        log_warning(logger, "## Operacion desconocida");
                }
                list_destroy_and_destroy_elements(paquete_recibido, free);
                break;
    
            default:
                break;
        }
    }
    return NULL;
}

void recibir_queries(int conexion, char* path_queries, int conexion_storage, int tamanio_bloque, t_log* logger, t_list* tablas_paginas, t_list* marcos, int retardo_memoria, char* algoritmo, t_puntero* puntero, int tamanio_memoria) {

    while(1) {
        log_debug(logger, "## Worker listo para esperar una query nueva");
        sem_post(&esta_libre);
        sem_wait(&query_nueva);
        int* query_id = &(query->id);
        int* program_counter = &(query->program_counter);
        char* path_query = query->path;

        log_info(logger, "## Query %d: Se recibe la Query. El path de operaciones es: %s", *query_id, path_query);

        char* full_path_query = combinar_path_query(path_queries, path_query);
        t_list* query_parseada = parsear_query(full_path_query);
    
        ejecutar_query(query_parseada, conexion, conexion_storage, tamanio_bloque, logger, query_id, *program_counter, tablas_paginas, marcos, retardo_memoria, algoritmo, puntero, tamanio_memoria);

        free(full_path_query);
        list_destroy_and_destroy_elements(query_parseada, free);
    }

}

t_respuesta_operacion instruccion_read(char* parametros, int conexion_storage, int conexion_master, t_list* tablas_paginas, t_list* marcos, int tamanio_pagina, int retardo_memoria, char* algoritmo, int tamanio_memoria, t_puntero* puntero, t_log* logger, int query_id) {
    char* token = strtok(parametros, " ");
    char* dos_puntos = strchr(token, ':');

    *dos_puntos = '\0';
    char* nombre_file = strdup(token);
    char* tag = strdup(dos_puntos + 1);

    token = strtok(NULL, " ");
    int direccion_base = atoi(token);

    token = strtok(NULL, " ");

    int a_leer = atoi(token);

    char* buffer = NULL;

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas, logger);

    t_respuesta_operacion respuesta = leer_de_memoria(marcos, tabla_paginas, a_leer, direccion_base, tamanio_pagina, conexion_storage, retardo_memoria, tamanio_memoria, algoritmo, tablas_paginas, puntero, logger, query_id, &buffer);
    if (respuesta != OPERACION_OK) {
        free(buffer);
        free(nombre_file);
        free(tag);
        return respuesta;
    }
    buffer[a_leer] = '\0';
    log_debug(logger, "## Se lee de memoria el File:Tag %s:%s. Contenido: %s", nombre_file, tag, buffer);

    t_paquete* paquete = crear_paquete();
    t_operacion operacion = MENSAJE_LECTURA;
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, &query_id, sizeof(int));
    agregar_a_paquete(paquete, buffer, strlen(buffer) + 1);
    enviar_paquete(paquete, conexion_master);
    eliminar_paquete(paquete);
    free(buffer);
    free(nombre_file);
    free(tag);

    return respuesta;
}

t_respuesta_operacion instruccion_write(char* parametros, int conexion_storage, t_list* tablas_paginas, t_list* marcos, int tamanio_pagina, int retardo_memoria, char* algoritmo, int tamanio_memoria, t_puntero* puntero, t_log* logger, int query_id) {
    char* token = strtok(parametros, " ");
    char* dos_puntos = strchr(token, ':');

    *dos_puntos = '\0';
    char* nombre_file = strdup(token);
    char* tag = strdup(dos_puntos + 1);

    token = strtok(NULL, " ");
    int direccion_base = atoi(token);

    token = strtok(NULL, " ");

    char* contenido = token;

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas, logger);

    t_respuesta_operacion respuesta = escribir_en_memoria(marcos, tabla_paginas, contenido, direccion_base, tamanio_pagina, conexion_storage, retardo_memoria, tamanio_memoria, algoritmo, tablas_paginas, puntero, logger, query_id);
    if (respuesta != OPERACION_OK) {
        free(nombre_file);
        free(tag);
        return respuesta;
    }
    log_debug(logger, "## Se escribe en memoria en el File:Tag %s:%s. Contenido: %s", nombre_file, tag, contenido);
    free(nombre_file);
    free(tag);

    return respuesta;
}

t_respuesta_operacion instruccion_flush(char* parametros, int conexion_storage, t_list* tablas_paginas, t_list* marcos, int tamanio_pagina, t_log* logger, int id_query) {
    char* parametro = strtok(parametros," ");
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    dos_puntos = strchr(parametro, ':');
    *dos_puntos = '\0';
    nombre_file = strdup(parametros);
    tag = strdup(dos_puntos + 1);

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas, logger);

    log_debug(logger, "## Se flushea el File:Tag %s:%s", nombre_file, tag);
    t_respuesta_operacion respuesta = flushear_filetag(marcos, tabla_paginas, conexion_storage, tamanio_pagina, id_query, logger);
    free(nombre_file);
    free(tag);

    return respuesta;
}

