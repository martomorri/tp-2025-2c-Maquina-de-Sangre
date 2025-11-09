#include "worker.h"
#include "memoria/memoria.h"

#define NUM_ARGS 2

pthread_mutex_t mutex_flag_desalojo;
int* flag_desalojo;

int main(int argc, char* argv[]) {

    flag_desalojo = malloc(sizeof(int));
    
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

    t_query_id_path query_id_path= handshake_master(conexion_master, MODULO_WORKER, id_worker, logger);

    full_path_query = combinar_path_query(path_queries, query_id_path.path);
    t_list* query_parseada = parsear_query(full_path_query);

    int conexion_storage = crear_conexion(ip_storage, puerto_storage);

    log_debug(logger, "## Worker %d se conecto con Storage", id_worker);

    int block_size_storage = handshake_storage(conexion_storage, id_worker, logger);

    t_list* marcos = iniciar_memoria(tam_memoria, block_size_storage);
    t_list* tablas_paginas = list_create();
    t_puntero* puntero = malloc(sizeof(t_puntero));
    puntero->indice_tabla = 0;
    puntero->numero_pagina = 0;
    pthread_mutex_init(&mutex_flag_desalojo, NULL);
    pthread_t hilo_desalojo;

    t_args_desalojo* info_desalojo = malloc(sizeof(t_args_desalojo));
    info_desalojo->flag_desalojo = 0;
    info_desalojo->conexion_master = conexion_master;
    info_desalojo->logger = logger;
    info_desalojo->marcos = marcos;
    info_desalojo->conexion_storage = conexion_storage;
    info_desalojo->tablas_paginas = tablas_paginas;
    info_desalojo->tamanio_pagina = block_size_storage;
    info_desalojo->query_id = *query_id_path.id;

    pthread_create(&hilo_desalojo, NULL, esperar_mensaje_desalojo, info_desalojo);
    pthread_detach(hilo_desalojo);
    
    ejecutar_query(query_parseada, conexion_master, conexion_storage, block_size_storage, logger, query_id_path.id, *query_id_path.program_counter, tablas_paginas, marcos, retardo_memoria, algoritmo_reemplazo, puntero);

    free(query_id_path.id);
    free(query_id_path.program_counter);
    free(query_id_path.path);
    free(full_path_query);
    list_destroy_and_destroy_elements(query_parseada, free);
    free(info_desalojo);

    recibir_queries(conexion_master, path_queries, conexion_storage, block_size_storage, logger, tablas_paginas, marcos, retardo_memoria, algoritmo_reemplazo, puntero);

    liberar_conexion(conexion_master);

    list_destroy_and_destroy_elements(marcos, free);
    list_destroy_and_destroy_elements(tablas_paginas, free);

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

    if(cod_op == -1) {
        log_error(logger, "## Master desconectado durante el handshake. No se recibio la operacion.");
        abort();
    }

    t_list* lista = recibir_paquete(conexion);
    int* query_id = list_get(lista, 0);
    int* program_counter = list_get(lista, 1);
    char* path_query = list_get(lista, 2);
    log_info(logger, "## Query %d: Se recibe la Query. El path de operaciones es: %s", *query_id, path_query);

    t_query_id_path query_id_path;

    query_id_path.id = malloc(sizeof(int));
    *(query_id_path.id) = *query_id;

    query_id_path.program_counter = malloc(sizeof(int));
    *(query_id_path.program_counter) = *program_counter;

    query_id_path.path = strdup(path_query);

    list_destroy_and_destroy_elements(lista, free);

    return query_id_path;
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
    char* full_path = malloc(strlen(path_queries) + strlen(path_query) + 1);
    strcpy(full_path, path_queries);
    strcat(full_path, path_query);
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

void ejecutar_query(t_list* query_parseada, int conexion_master, int conexion_storage, int block_size_storage, t_log* logger, int* id_query, int program_counter, t_list* tablas_paginas, t_list* marcos, int retardo_memoria, char* algoritmo, t_puntero* puntero) {
    int cant_instrucciones = list_size(query_parseada);
    int debe_esperar = 0;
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
            t_paquete* paquete = crear_paquete();
            t_operacion operacion_desalojar = QUERY_DESALOJADA;
            agregar_a_paquete(paquete, &operacion_desalojar, sizeof(t_operacion));
            agregar_a_paquete(paquete, &program_counter, sizeof(int));
            enviar_paquete(paquete, conexion_master);
            eliminar_paquete(paquete);
            log_info(logger, "## Query %d: Desalojada por pedido del Master", *id_query);

            break;
        } else {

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

            log_info(logger, "## Query %d: FETCH - Program Counter: %d - %s", *id_query, program_counter, instruccion);

            t_respuesta_operacion operacion = obtener_operacion_enum(instruccion);
            debe_esperar = ejecutar_instruccion(operacion, parametros, conexion_storage, conexion_master, block_size_storage, tablas_paginas, marcos, retardo_memoria, algoritmo, puntero, logger, *id_query);

            log_info(logger, "## Query %d: - Instrucción realizada: %s", *id_query, instruccion);

            if (debe_esperar) {
                respuesta_operacion = esperar_respuesta_storage(conexion_storage);
                // FALTA CONTROLAR TODOS LOS ERRORES!
                if (respuesta_operacion != OPERACION_OK) {
                    printf("Error al ejecutar instrucción %d\n", program_counter);
                    t_paquete* paquete = crear_paquete();
                    agregar_a_paquete(paquete, id_query, sizeof(int));
                    agregar_a_paquete(paquete, &respuesta_operacion, sizeof(t_respuesta_operacion));
                    enviar_paquete(paquete, conexion_master);
                    eliminar_paquete(paquete);
                    free(copia);
                    break;
                }
            }

            free(copia);
            program_counter++;
        }
    }
}

int ejecutar_instruccion(t_operacion instruccion, char* parametros, int conexion_storage, int conexion_master, int block_size_storage, t_list* tablas_paginas, t_list* marcos, int retardo_memoria, char* algoritmo, t_puntero* puntero, t_log* logger, int query_id) {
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
            instruccion_write(parametros, conexion_storage, tablas_paginas, marcos, block_size_storage, retardo_memoria, algoritmo, block_size_storage, puntero, logger, query_id);
            break;

        case LEER_BLOQUE:
            instruccion_read(parametros, conexion_storage, conexion_master, tablas_paginas, marcos, block_size_storage, retardo_memoria, algoritmo, block_size_storage, puntero, logger, query_id);
            break;
        

        case CREAR_TAG:
            instruccion_tag(parametros, conexion_storage);
            debe_esperar = 1;
            break;

        case COMMIT_TAG:
            instruccion_commit(parametros, conexion_storage, marcos, tablas_paginas, block_size_storage, query_id);
            debe_esperar = 1;
            break;

        case FLUSH:
            instruccion_flush(parametros, conexion_storage, tablas_paginas, marcos, block_size_storage);
            break;

        case ELIMINAR_ARCHIVO:
            instruccion_delete(parametros, conexion_storage);
            debe_esperar = 1;
            break;

        case FIN_QUERY:
            enviar_int(FIN_QUERY, conexion_master);
            break;

        default:
            log_warning(logger, "## Operacion no reconocida: %d", instruccion);
            break;
    }
    return debe_esperar;
}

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
                agregar_a_paquete(paquete, parametro, strlen(parametro)+1); // Que me mandas aca?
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
    t_paquete* paquete;
    char* token;
    char* dos_puntos;
    char* nombre_file;
    char* tag;

    paquete = crear_paquete();
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));

    token = strtok(parametros, " ");

    while (token != NULL) {
        dos_puntos = strchr(token, ':');
        *dos_puntos = '\0';
        nombre_file = strdup(token);
        tag = strdup(dos_puntos + 1);

        agregar_a_paquete(paquete, nombre_file, strlen(nombre_file) + 1);
        agregar_a_paquete(paquete, tag, strlen(tag) + 1);

        token = strtok(NULL, " ");
    }

    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
    free(tag);
}

void instruccion_commit(char* parametros, int conexion_storage, t_list* marcos, t_list* tablas_paginas, int tamanio_pagina, int query_id) {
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
    tag = strdup(dos_puntos + 1);


    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas);
    flushear_filetag(marcos, tabla_paginas, conexion_storage, tamanio_pagina, query_id);


    agregar_a_paquete(paquete, nombre_file, strlen(nombre_file)+1);
    agregar_a_paquete(paquete, tag, strlen(nombre_file)+1);
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);
    free(nombre_file);
    free(tag);
}

t_respuesta_operacion esperar_respuesta_storage(int conexion_storage) {

    int cod_op = recibir_operacion(conexion_storage);
    if (cod_op == -1) {
        printf("Storage desconectado durante la espera de respuesta.\n");
        abort();
    }

    t_respuesta_operacion respuesta_de_instruccion = recibir_int(conexion_storage);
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

void* esperar_mensaje_desalojo(void* arg) {
    t_args_desalojo* args = (t_args_desalojo*) arg;
    int* flag_desalojo = args->flag_desalojo;
    int conexion_master = args->conexion_master;
    t_log* logger = args->logger;
    t_list* marcos = args->marcos;
    t_list* tablas_paginas = args->tablas_paginas;
    int conexion_storage = args->conexion_storage;
    int tamanio_pagina = args->tamanio_pagina;
    int query_id = args->query_id;
    int cod_op = recibir_operacion(conexion_master);
    t_tabla_paginas* tabla_paginas;
    switch (cod_op) {
        case MENSAJE:
            t_operacion op = recibir_int(conexion_master);
            if (op == DESALOJAR_QUERY) {
                
                for(int i=0; i< list_size(tablas_paginas); i++) {
                    tabla_paginas = list_get(tablas_paginas, i);
                    flushear_filetag(marcos, tabla_paginas, conexion_storage, tamanio_pagina, query_id);
                }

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

void recibir_queries(int conexion, char* path_queries, int conexion_storage, int tamanio_bloque, t_log* logger, t_list* tablas_paginas, t_list* marcos, int retardo_memoria, char* algoritmo, t_puntero* puntero){

    while(1){
        int cod_op = recibir_operacion(conexion);
        if(cod_op == -1) {
            log_error(logger, "## Master desconectado. No se recibio la operacion.");
            abort();
        }

        t_list* lista = recibir_paquete(conexion);
        int* query_id = list_get(lista, 0);
        int* program_counter = list_get(lista, 1);
        char* path_query = list_get(lista, 2);

        char* full_path_query = combinar_path_query(path_queries, path_query);
        t_list* query_parseada = parsear_query(full_path_query);

        pthread_mutex_init(&mutex_flag_desalojo, NULL);
        pthread_t hilo_desalojo;

        t_args_desalojo* args_desalojo = malloc(sizeof(t_args_desalojo));
        args_desalojo->flag_desalojo = 0;
        args_desalojo->conexion_master = conexion;
        args_desalojo->logger = logger;
        args_desalojo->marcos = marcos;
        args_desalojo->conexion_storage = conexion_storage;
        args_desalojo->tablas_paginas = tablas_paginas;
        args_desalojo->tamanio_pagina = tamanio_bloque;
        args_desalojo->query_id = *query_id;

        pthread_create(&hilo_desalojo, NULL, esperar_mensaje_desalojo, args_desalojo);
        pthread_detach(hilo_desalojo);
    
        ejecutar_query(query_parseada, conexion, conexion_storage, tamanio_bloque, logger, query_id, *program_counter, tablas_paginas, marcos, retardo_memoria, algoritmo, puntero);

        list_destroy_and_destroy_elements(lista, free);
        list_destroy_and_destroy_elements(query_parseada, free);
        free(args_desalojo);
    }

}

void instruccion_read(char* parametros, int conexion_storage, int conexion_master, t_list* tablas_paginas, t_list* marcos, int tamanio_pagina, int retardo_memoria, char* algoritmo, int tamanio_memoria, t_puntero* puntero, t_log* logger, int query_id) {
    char* token = strtok(parametros, " ");
    char* dos_puntos = strchr(token, ':');

    *dos_puntos = '\0';
    char* nombre_file = strdup(token);
    char* tag = strdup(dos_puntos + 1);

    token = strtok(NULL, " ");
    int direccion_base = atoi(token);

    token = strtok(NULL, " ");

    int a_leer = atoi(token);

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas);

    char* buffer = leer_de_memoria(marcos, tabla_paginas, a_leer, direccion_base, tamanio_pagina, conexion_storage, retardo_memoria, tamanio_memoria, algoritmo, tablas_paginas, puntero, logger, query_id);

    t_paquete* paquete = crear_paquete();
    t_operacion operacion = MENSAJE_LECTURA;
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, buffer, strlen(buffer)+1);
    enviar_paquete(paquete, conexion_master);
    eliminar_paquete(paquete);

    free(nombre_file);
    free(tag);
}

void instruccion_write(char* parametros, int conexion_storage, t_list* tablas_paginas, t_list* marcos, int tamanio_pagina, int retardo_memoria, char* algoritmo, int tamanio_memoria, t_puntero* puntero, t_log* logger, int query_id){
    char* token = strtok(parametros, " ");
    char* dos_puntos = strchr(token, ':');

    *dos_puntos = '\0';
    char* nombre_file = strdup(token);
    char* tag = strdup(dos_puntos + 1);

    token = strtok(NULL, " ");
    int direccion_base = atoi(token);

    token = strtok(NULL, " ");

    char* contenido = token;

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas);

    escribir_en_memoria(marcos, tabla_paginas, contenido, direccion_base, tamanio_pagina, conexion_storage, retardo_memoria, tamanio_memoria, algoritmo, tablas_paginas, puntero, logger, query_id);
    free(nombre_file);
    free(tag);
}

void instruccion_flush(char* parametros, int conexion_storage, t_list* tablas_paginas, t_list* marcos, int tamanio_pagina){
    char* parametro = strtok(parametros," ");
    char* nombre_file;
    char* tag;
    char* dos_puntos;
    parametro = strtok(NULL," ");
    dos_puntos = strchr(parametro, ':');
    *dos_puntos = '\0';
    nombre_file = strdup(parametros);
    tag = strdup(dos_puntos + 1);

    t_tabla_paginas* tabla_paginas = obtener_tabla_paginas(nombre_file, tag, tablas_paginas);

    flushear_filetag(marcos, tabla_paginas, conexion_storage, tamanio_pagina, -1);
    free(nombre_file);
    free(tag);
}

