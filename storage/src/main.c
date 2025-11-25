#include "storage.h"

#define NUM_ARGS 1

pthread_mutex_t mutex_clientes;
pthread_mutex_t mutex_bitmap;
pthread_mutex_t mutex_fs;

int main(int argc, char* argv[]) {
    
    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    char* archivo_config = argv[1];

    char* puerto_escucha;
    int fresh_start;
    char* punto_montaje;
    int retardo_operacion;
    int retardo_acceso_bloque;
    t_log_level log_level;

    t_log* logger;
	t_config* config;

    config = iniciar_config(archivo_config);

	if (config == NULL) {
		printf("No se pudo crear el config.\n");
		abort();
	}

    t_config* superblock_config = iniciar_config("superblock.config");

    if (superblock_config == NULL) {
        printf("No se pudo crear el superblock config.\n");
        config_destroy(config);
        abort();
    }

    int fs_size, block_size;

    puerto_escucha = config_get_string_value(config, "PUERTO_ESCUCHA");
    fresh_start = string_equals_ignore_case(config_get_string_value(config, "FRESH_START"), "TRUE");
    punto_montaje = config_get_string_value(config, "PUNTO_MONTAJE");
    retardo_operacion = config_get_int_value(config, "RETARDO_OPERACION");
    retardo_acceso_bloque = config_get_int_value(config, "RETARDO_ACCESO_BLOQUE");
    log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

    fs_size = config_get_int_value(superblock_config, "FS_SIZE");
    block_size = config_get_int_value(superblock_config, "BLOCK_SIZE");

    logger = iniciar_logger(log_level, "Storage");

    if (logger == NULL) {
		printf("No se pudo crear el logger.\n");
        config_destroy(config);
        config_destroy(superblock_config);
		abort();
	}

    log_debug(logger, "## Logger Iniciado");

    t_bitarray* bitmap;
    void* bitmap_ptr = NULL;

    inicializar_fs(fresh_start, punto_montaje, fs_size, block_size, &bitmap, &bitmap_ptr, logger);

    log_debug(logger, "## FS inicializado. Tamaño: %d - Block Size: %d", fs_size, block_size);

    int conexion_storage = iniciar_servidor(puerto_escucha, logger);

    log_debug(logger, "## Storage listo para recibir mensajes");

    t_list* lista_workers = list_create();
    pthread_mutex_init(&mutex_clientes, NULL);
    pthread_mutex_init(&mutex_bitmap, NULL);
    pthread_mutex_init(&mutex_fs, NULL);

    while (1) {
        pthread_t thread;
        int conexion_cliente = esperar_cliente(conexion_storage);

        t_conexion* parametros = malloc(sizeof(t_conexion));
        parametros->conexion = conexion_cliente;
        parametros->logger = logger;
        parametros->lista_clientes = lista_workers;
        parametros->fs_size = fs_size;
        parametros->block_size = block_size;
        parametros->retardo_operacion = retardo_operacion;
        parametros->retardo_acceso_bloque = retardo_acceso_bloque;
        parametros->punto_montaje = punto_montaje;
        parametros->bitmap = bitmap;

        pthread_create(&thread, NULL, atender_worker, parametros);
        pthread_detach(thread);
    }

    if (bitmap != NULL) {
        int n_bloques = fs_size / block_size;
        size_t bitmap_bytes = (n_bloques + 7) / 8;
        liberar_bitmap(bitmap, bitmap_ptr, bitmap_bytes);
    }

    pthread_mutex_lock(&mutex_clientes);
    list_destroy_and_destroy_elements(lista_workers, liberar_cliente);
    pthread_mutex_unlock(&mutex_clientes);

    pthread_mutex_destroy(&mutex_clientes);
    pthread_mutex_destroy(&mutex_bitmap);
    pthread_mutex_destroy(&mutex_fs);

    config_destroy(superblock_config);
    terminar_programa(conexion_storage, logger, config);
    return 0;
}

void* atender_worker(void* arg)
{
    t_conexion* parametros = (t_conexion*) arg;
    int conexion_cliente = parametros->conexion;
    t_log* logger = parametros->logger;
    t_list* lista_clientes = parametros->lista_clientes;
    int fs_size = parametros->fs_size;
    int block_size = parametros->block_size;
    int retardo_operacion = parametros->retardo_operacion;
    int retardo_acceso_bloque = parametros->retardo_acceso_bloque;
    char* punto_montaje = parametros->punto_montaje;
    t_bitarray* bitmap = parametros->bitmap;

    int cod_op = recibir_operacion(conexion_cliente);
    int id_worker;
    if (cod_op == MENSAJE)
        id_worker = recibir_int(conexion_cliente);

    t_worker* worker = malloc(sizeof(t_worker));
    worker->id_worker = id_worker;
    worker->id_query = -1;

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_cliente;
    cliente->modulo = MODULO_WORKER;
    cliente->info = worker;

    pthread_mutex_lock(&mutex_clientes);
    list_add(lista_clientes, cliente);

    log_info(logger, "## Se conecta el Worker %d - Cantidad de Workers: %d",
             id_worker, list_size(lista_clientes));
    pthread_mutex_unlock(&mutex_clientes);

    enviar_int(block_size, conexion_cliente);

    log_debug(logger, "## Worker %d - Block Size enviado: %d", id_worker, block_size);

    while (1) {
        cod_op = recibir_operacion(conexion_cliente);
        // log_debug(logger, "## Operacion recibida: %d", cod_op);
        if (cod_op == -1) {
            pthread_mutex_lock(&mutex_clientes);
            list_remove_element(lista_clientes, cliente);

            log_info(logger, "## Se desconecta el Worker %d - Cantidad de Workers: %d",
                     id_worker, list_size(lista_clientes));
            pthread_mutex_unlock(&mutex_clientes);

            liberar_cliente(cliente);
            break;
        }

        if (cod_op == PAQUETE) {
            t_list* paquete = recibir_paquete(conexion_cliente);
            log_debug(logger, "## Se recibe un paquete del worker");
            t_operacion operacion = *(t_operacion*) list_get(paquete, 0);
            int id_query = *(int*) list_get(paquete, 1);
            worker->id_query = id_query;
            char* nombre_file;
            char* nombre_tag;
            int respuesta;
            int nro_bloque;
            char* datos;

            switch (operacion) {
                case CREAR_ARCHIVO:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    log_debug(logger, "## Worker %d solicita CREAR_ARCHIVO %s:%s", id_worker, nombre_file, nombre_tag);
                    usleep(retardo_operacion * 1000);
                    respuesta = crear_file(worker->id_query, conexion_cliente, logger, punto_montaje, nombre_file, nombre_tag);
                    enviar_int(respuesta, conexion_cliente);
                    log_debug(logger, "## Worker %d - CREAR_ARCHIVO procesado", id_worker);
                    break;
    
                case TRUNCAR_ARCHIVO:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    int nuevo_tamanio = *(int*) list_get(paquete, 4);
                    log_debug(logger, "## Worker %d solicita TRUNCAR_ARCHIVO %s:%s a %d bytes", id_worker, nombre_file, nombre_tag, nuevo_tamanio);
                    usleep(retardo_operacion * 1000);
                    respuesta = truncar_file_tag(worker->id_query, conexion_cliente, logger, punto_montaje, block_size, bitmap, nombre_file, nombre_tag, nuevo_tamanio);
                    enviar_int(respuesta, conexion_cliente);
                    log_debug(logger, "## Worker %d - TRUNCAR_ARCHIVO procesado", id_worker);
                    break;
    
                    
                case CREAR_TAG:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    char* file_destino = list_get(paquete, 4);
                    char* tag_destino = list_get(paquete, 5);
                    log_debug(logger, "## Worker %d solicita crear Tag %s:%s desde %s:%s", id_worker, file_destino, tag_destino, nombre_file, nombre_tag);
                    usleep(retardo_operacion * 1000);
                    respuesta = crear_tag(worker->id_query, conexion_cliente, logger, punto_montaje, nombre_file, nombre_tag, file_destino, tag_destino);
                    enviar_int(respuesta, conexion_cliente);
                    log_debug(logger, "## Worker %d - CREAR_TAG procesado", id_worker);
                    break;
                    
                case COMMIT_TAG:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    log_debug(logger, "## Worker %d solicita COMMIT_TAG %s:%s", id_worker, nombre_file, nombre_tag);
                    usleep(retardo_operacion * 1000);
                    respuesta = commit_tag(worker->id_query, conexion_cliente, logger, punto_montaje, block_size, fs_size, bitmap, retardo_acceso_bloque, nombre_file, nombre_tag);
                    enviar_int(respuesta, conexion_cliente);
                    log_debug(logger, "## Worker %d - COMMIT_TAG procesado", id_worker);
                    break;
    
                case ESCRIBIR_BLOQUE:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    nro_bloque = *(int*) list_get(paquete, 4);
                    datos = list_get(paquete, 5);
                    log_debug(logger, "## Worker %d solicita ESCRIBIR_BLOQUE %s:%s Bloque %d", id_worker, nombre_file, nombre_tag, nro_bloque);
                    usleep(retardo_operacion * 1000);
                    usleep(retardo_acceso_bloque * 1000);
                    respuesta = escribir_bloque(worker->id_query, conexion_cliente, logger, punto_montaje, block_size, fs_size, bitmap, nombre_file, nombre_tag, nro_bloque, datos);
                    enviar_int(respuesta, conexion_cliente);
                    break;
    
                case LEER_BLOQUE:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    nro_bloque = *(int*) list_get(paquete, 4);
                    log_debug(logger, "## Worker %d solicita LEER_BLOQUE %d del File %s:%s", id_worker, nro_bloque, nombre_file, nombre_tag);
                    usleep(retardo_operacion * 1000);
                    usleep(retardo_acceso_bloque * 1000);
                    datos = malloc(block_size);
                    respuesta = leer_bloque(worker->id_query, conexion_cliente, logger, punto_montaje, nombre_file, nombre_tag, block_size, nro_bloque, datos);
                    t_paquete* bloque_leido = crear_paquete();
                    agregar_a_paquete(bloque_leido, &respuesta, sizeof(t_respuesta_operacion));
                    if (respuesta == OPERACION_OK && datos != NULL)
                        agregar_a_paquete(bloque_leido, datos, block_size);
                    enviar_paquete(bloque_leido, conexion_cliente);
                    eliminar_paquete(bloque_leido);
                    free(datos);
                    log_debug(logger, "## Worker %d - LEER_BLOQUE procesado", id_worker);
                    break;
                    
                case ELIMINAR_ARCHIVO:
                    nombre_file = list_get(paquete, 2);
                    nombre_tag  = list_get(paquete, 3);
                    log_debug(logger, "## Worker %d solicita ELIMINAR_ARCHIVO %s:%s", id_worker, nombre_file, nombre_tag);
                    usleep(retardo_operacion * 1000);
                    respuesta = eliminar_tag(worker->id_query, conexion_cliente, logger, punto_montaje, bitmap, nombre_file, nombre_tag);
                    enviar_int(respuesta, conexion_cliente);
                    log_debug(logger, "## Worker %d - ELIMINAR_ARCHIVO procesado", id_worker);
                    break;

                default:
                    log_warning(logger, "## Worker %d envió una operación desconocida (%d)", id_worker, cod_op);
                    break;
            }
            // Liberar paquete recibido
            list_destroy_and_destroy_elements(paquete, free);
        }

    }

    free(parametros);
    return NULL;
}

// OPERACIONES

int crear_file(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* nombre_tag) {
    // Crear estructura de carpetas
    char path[1024];

    pthread_mutex_lock(&mutex_fs);

    // /files/<nombre_file>
    snprintf(path, sizeof(path), "%s/files/%s", punto_montaje_global, nombre_file);
    if (!access(path, F_OK)) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: El File %s ya existe", nombre_file);
        return ERROR_FILE_PREEXISTENTE;
    } else {
        mkdir(path, 0777);
        log_debug(logger, "## Se crea el directorio inicial para el File %s", nombre_file);
    
        // /files/<nombre_file>/<nombre_tag>
        snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
        if (!access(path, F_OK)) {
            pthread_mutex_unlock(&mutex_fs);
            log_error(logger, "## Error: El Tag %s ya existe en el File %s", nombre_tag, nombre_file);
            return ERROR_TAG_PREEXISTENTE;
        } else {
            mkdir(path, 0777);
            log_debug(logger, "## Se crea el directorio para el Tag %s dentro del File %s", nombre_tag, nombre_file);
        
            // /files/<nombre_file>/<nombre_tag>/logical_blocks
            snprintf(path, sizeof(path), "%s/files/%s/%s/logical_blocks", punto_montaje_global, nombre_file, nombre_tag);
            mkdir(path, 0777);
            log_debug(logger, "## Se crea el directorio logical_blocks para el File %s:%s", nombre_file, nombre_tag);
        
            // Crear metadata.config
            snprintf(path, sizeof(path), "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
            FILE* f = fopen(path, "w");
            fclose(f);
            t_config* metadata = config_create(path);

            config_set_value(metadata, "TAMAÑO", "0");
            config_set_value(metadata, "BLOCKS", "[]");
            config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");
            config_save(metadata);
            config_destroy(metadata);
            log_debug(logger, "## Se crea el metadata.config para el File %s:%s", nombre_file, nombre_tag);
        
            pthread_mutex_unlock(&mutex_fs);
        
            log_info(logger, "## %d - File Creado %s:%s", id_query, nombre_file, nombre_tag);
        }
    }

    return OPERACION_OK;
}

int truncar_file_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, int block_size, t_bitarray* bitmap_global, char* nombre_file, char* nombre_tag, int nuevo_tamanio) {
    pthread_mutex_lock(&mutex_fs);

    char path[1024];
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);

    // Validar que el file exista
    snprintf(path, sizeof(path), "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    // Abrir metadata.config
    snprintf(path, sizeof(path), "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return ERROR_FILE_INEXISTENTE;
    }

    int tamanio_actual = config_get_int_value(metadata, "TAMAÑO");

    int bloques_actuales = (tamanio_actual + block_size - 1) / block_size;
    int bloques_necesarios = (nuevo_tamanio + block_size - 1) / block_size;

    log_debug(logger, "## Truncando %s:%s de %d a %d bytes (%d -> %d bloques)",
              nombre_file, nombre_tag, tamanio_actual, nuevo_tamanio,
              bloques_actuales, bloques_necesarios);

    char** bloques_array = config_get_array_value(metadata, "BLOCKS");

    // AGRANDAR: agregar hardlinks al bloque 0
    if (bloques_necesarios > bloques_actuales) {
        for (int i = bloques_actuales; i < bloques_necesarios; i++) {
            char path_block[1024];
            snprintf(path_block, sizeof(path_block), "%s/physical_blocks/block0000.dat", punto_montaje_global);

            char path_link[1024];
            snprintf(path_link, sizeof(path_link), "%s/files/%s/%s/logical_blocks/%06d.dat",
                    punto_montaje_global, nombre_file, nombre_tag, i);

            if (link(path_block, path_link) == -1) {
                log_error(logger, "## Error creando hard link %s -> %s: %s",
                          path_link, path_block, strerror(errno));
                config_destroy(metadata);
                string_array_destroy(bloques_array);
                pthread_mutex_unlock(&mutex_fs);
                return -1;
            }
            string_array_push(&bloques_array, strdup("0"));

            // LOG OBLIGATORIO: Hard Link Agregado
            log_info(logger,
                     "## %d - %s:%s Se agregó el hard link del bloque lógico %d al bloque físico 0",
                     id_query, nombre_file, nombre_tag, i);
        }
    }

    // ACHICAR: eliminar hardlinks sobrantes
    if (bloques_necesarios < bloques_actuales) {
        for (int i = bloques_actuales - 1; i >= bloques_necesarios; i--) {
            char path_logical[1024];
            snprintf(path_logical, sizeof(path_logical), "%s/files/%s/%s/logical_blocks/%06d.dat",
                    punto_montaje_global, nombre_file, nombre_tag, i);

            // Obtener número del bloque físico
            int bloque_fisico = atoi(bloques_array[i]);
            char path_real[1024];
            snprintf(path_real, sizeof(path_real),
                        "%s/physical_blocks/block%04d.dat",
                        punto_montaje_global, bloque_fisico);

            // Verificar que el bloque existe
            struct stat st;
            if (stat(path_real, &st) == -1) {
                log_error(logger, "## Error al hacer stat(%s): %s", path_real, strerror(errno));
                config_destroy(metadata);
                string_array_destroy(bloques_array);
                pthread_mutex_unlock(&mutex_fs);
                return -1;
            }

            // Eliminar el link lógico
            if (unlink(path_logical) == -1) {
                config_destroy(metadata);
                string_array_destroy(bloques_array);
                pthread_mutex_unlock(&mutex_fs);
                log_error(logger, "## Error eliminando bloque lógico %s: %s", path_logical, strerror(errno));
                return -1;
            }
            char* bloque_logico_eliminado = string_array_pop(bloques_array);
            free(bloque_logico_eliminado);

            // LOG OBLIGATORIO: Hard Link Eliminado
            log_info(logger,
                     "## %d - %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d",
                     id_query, nombre_file, nombre_tag, i, bloque_fisico);

            // Verificar si el bloque físico sigue referenciado
            if (stat(path_real, &st) == 0) {
                if (st.st_nlink == 1) { // ya no hay links duros restantes
                    pthread_mutex_lock(&mutex_bitmap);
                    bitarray_clean_bit(bitmap_global, bloque_fisico);
                    pthread_mutex_unlock(&mutex_bitmap);
                    log_info(logger,
                             "##%d - Bloque Físico Liberado - Número de Bloque: %d",
                             id_query, bloque_fisico);
                }
            } else {
                config_destroy(metadata);
                string_array_destroy(bloques_array);
                pthread_mutex_unlock(&mutex_fs);
                log_error(logger, "## Error al hacer stat(%s): %s", path_real, strerror(errno));
                return -1;
            }
        }
    }

    // Actualizar metadata
    char* joined = string_array_join_with(bloques_array, ","); // "17,2,5,10,8"

    char* bloques_str = string_from_format("[%s]", joined); // "[17,2,5,10,8]"

    config_set_value(metadata, "BLOCKS", bloques_str);

    char* tamanio_str = string_itoa(nuevo_tamanio);
    config_set_value(metadata, "TAMAÑO", tamanio_str);
    log_debug(logger, "## Metadata actualizado de %s:%s - Nuevo tamaño: %d bytes - Nuevos bloques: %s",
              nombre_file, nombre_tag, nuevo_tamanio, bloques_str);
    
    free(tamanio_str);
    free(bloques_str);
    free(joined);
    config_save(metadata);
    string_array_destroy(bloques_array);
    config_destroy(metadata);

    pthread_mutex_unlock(&mutex_fs);

    // LOG OBLIGATORIO: File Truncado
    log_info(logger, "## %d - File Truncado %s:%s - Tamaño: %d",
             id_query, nombre_file, nombre_tag, nuevo_tamanio);

    return OPERACION_OK;
}

int crear_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* tag_origen, char* file_destino, char* tag_destino) {
    
    // Armar rutas
    size_t len_origen = snprintf(NULL, 0, "%s/files/%s/%s", punto_montaje_global, nombre_file, tag_origen);
    char* path_origen = malloc(len_origen + 1);
    sprintf(path_origen, "%s/files/%s/%s", punto_montaje_global, nombre_file, tag_origen);

    size_t len_destino = snprintf(NULL, 0, "%s/files/%s/%s", punto_montaje_global, file_destino, tag_destino);
    char* path_destino = malloc(len_destino + 1);
    sprintf(path_destino, "%s/files/%s/%s", punto_montaje_global, file_destino, tag_destino);

    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    snprintf(path_origen, len_origen, "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path_origen, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        free(path_origen);
        free(path_destino);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag origen exista
    sprintf(path_origen, "%s/files/%s/%s", punto_montaje_global, nombre_file, tag_origen);
    if (access(path_origen, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag origen %s:%s inexistente", nombre_file, tag_origen);
        free(path_origen);
        free(path_destino);
        return ERROR_TAG_INEXISTENTE;
    }

    // Validar que el tag destino NO exista
    if (access(path_destino, F_OK) == 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag destino %s:%s ya existe", nombre_file, tag_destino);
        free(path_origen);
        free(path_destino);
        return ERROR_TAG_PREEXISTENTE;
    }

    // Copiar directorio origen a destino
    if (clonar_tag_con_hardlinks(path_origen, path_destino) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error clonando tag %s -> %s", tag_origen, tag_destino);
        free(path_origen);
        free(path_destino);
        return -1;
    }
    log_debug(logger, "## Se copia el Tag %s:%s al nuevo Tag %s", nombre_file, tag_origen, tag_destino);

    // Modificar el metadata del tag destino
    char path_metadata[1024];
    snprintf(path_metadata, sizeof(path_metadata), "%s/metadata.config", path_destino);
    t_config* metadata = config_create(path_metadata);

    if (metadata == NULL) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata en %s", path_metadata);
        free(path_origen);
        free(path_destino);
        return -1;
    }

    config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");
    config_save(metadata);
    config_destroy(metadata);

    pthread_mutex_unlock(&mutex_fs);

    log_info(logger, "## %d - Tag creado %s:%s", id_query, nombre_file, tag_destino);
    free(path_origen);
    free(path_destino);
    return OPERACION_OK;
}

int commit_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, int block_size, int fs_size, t_bitarray* bitmap, int retardo_acceso_bloque, char* nombre_file, char* nombre_tag) {
    char path[1024];
    
    pthread_mutex_lock(&mutex_fs);
    
    // Validar que el file exista
    snprintf(path, sizeof(path), "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    // Abrir metadata.config
    snprintf(path, sizeof(path), "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return -1;
    }

    if (string_equals_ignore_case(config_get_string_value(metadata, "ESTADO"), "COMMITED")) {
        log_debug(logger, "## El Tag %s:%s ya se encuentra COMMITED", nombre_file, nombre_tag);
        pthread_mutex_unlock(&mutex_fs);
        config_destroy(metadata);
        return OPERACION_OK;
    }

    // Obtener tamanio para calcular bloques lógicos totales
    int tamanio = config_get_int_value(metadata, "TAMAÑO");
    int bloques_totales = tamanio / block_size;

    // Calculamos los hashes de cada bloque lógico
    t_list* lista_hashes = list_create();
    for (int i = 0; i < bloques_totales; i++) {
        char path_bloque[1024];
        snprintf(path_bloque, sizeof(path_bloque), "%s/files/%s/%s/logical_blocks/%06d.dat",
                punto_montaje_global, nombre_file, nombre_tag, i);

        usleep(retardo_acceso_bloque * 1000);
        FILE* f = fopen(path_bloque, "rb");
        if (!f) {
            log_error(logger, "## No se pudo abrir el bloque %s para calcular hash", path_bloque);
            list_destroy_and_destroy_elements(lista_hashes, free);
            config_destroy(metadata);
            pthread_mutex_unlock(&mutex_fs);
            return -1;
        }

        void* buffer = malloc(block_size);
        fread(buffer, 1, block_size, f);
        fclose(f);

        char* hash = crypto_md5(buffer, block_size);
        free(buffer);
        list_add(lista_hashes, hash);
    }
    log_debug(logger, "## Se calcularon los hashes de los %d bloques lógicos de %s:%s",
              bloques_totales, nombre_file, nombre_tag);

    // Guardamos los hashes en blocks_hash_index.config
    snprintf(path, sizeof(path), "%s/blocks_hash_index.config", punto_montaje_global);
    t_config* hash_index = config_create(path);
    if (!hash_index) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error creando blocks_hash_index en %s", path);
        list_destroy_and_destroy_elements(lista_hashes, free);
        return -1;
    }

    char** bloques_array = config_get_array_value(metadata, "BLOCKS");
    char path_bloque[1024];
    for (int i = 0; i < list_size(lista_hashes); i++) {
        snprintf(path_bloque, sizeof(path_bloque), "%s/files/%s/%s/logical_blocks/%06d.dat",
                punto_montaje_global, nombre_file, nombre_tag, i);
        char* hash = list_get(lista_hashes, i);

        int bloque_fisico_actual = atoi(bloques_array[i]);

        // Deduplicacion: verificar si hay otro hash igual al calculado
        if (config_has_property(hash_index, hash)) {
            log_debug(logger, "## Deduplicación: El bloque lógico %d de %s:%s con hash %s ya existe",
                      i, nombre_file, nombre_tag, hash);
            char* bloque = config_get_string_value(hash_index, hash);
            int bloque_fisico_confirmado = atoi(bloque + 5); // blockXXXX -> XXXX

            if (atoi(bloque) == bloque_fisico_actual) break;

            // Cambiar el hardlink del bloque lógico al bloque físico existente
            // Libero el bloque físico actual si ya no tiene más links
            unlink(path_bloque);
            log_debug(logger, "## Se elimina el hard link lógico %s para reasignarlo", path_bloque);

            char path_bloque_fisico[1024];
            snprintf(path_bloque_fisico, sizeof(path_bloque_fisico), "%s/physical_blocks/block%04d.dat",
                    punto_montaje_global, bloque_fisico_actual);

            struct stat st;
            if (stat(path_bloque_fisico, &st) == 0 && st.st_nlink == 1) {
                log_debug(logger, "## El bloque físico %d ya no tiene links restantes", bloque_fisico_actual);
                
                pthread_mutex_lock(&mutex_bitmap);
                bitarray_clean_bit(bitmap, bloque_fisico_actual);
                msync(bitmap->bitarray, bitarray_get_max_bit(bitmap)/8, MS_SYNC);
                pthread_mutex_unlock(&mutex_bitmap);

                log_info(logger, "## %d - Bloque Físico Liberado - Número de Bloque: %d",
                        id_query, bloque_fisico_actual);
            }
            
            snprintf(path_bloque_fisico, sizeof(path_bloque_fisico), "%s/physical_blocks/%s.dat", punto_montaje_global, bloque);
            if (link(path_bloque_fisico, path_bloque) == -1) {
                pthread_mutex_unlock(&mutex_fs);
                log_error(logger, "## Error creando hard link %s -> %s: %s",
                          path_bloque, path_bloque_fisico, strerror(errno));
                config_destroy(hash_index);
                string_array_destroy(bloques_array);
                list_destroy_and_destroy_elements(lista_hashes, free);
                return -1;
            }
            char* old = string_array_replace(bloques_array, i, string_itoa(bloque_fisico_confirmado));
            free(old);
            log_info(logger, "## %d - %s:%s Bloque Lógico %d se reasigna de %d a %d",
                     id_query, nombre_file, nombre_tag, i, bloque_fisico_actual, bloque_fisico_confirmado);
        } else {
            char bloque[32];
            snprintf(bloque, sizeof(bloque), "block%04d", bloque_fisico_actual);
            config_set_value(hash_index, hash, bloque);
        }
    }

    char* joined = string_array_join_with(bloques_array, ","); // "17,2,5,10,8"

    char* bloques_str = string_from_format("[%s]", joined); // "[17,2,5,10,8]"

    config_set_value(metadata, "BLOCKS", bloques_str);
    log_debug(logger, "## Metadata actualizado de %s:%s - Nuevos bloques: %s",
              nombre_file, nombre_tag, bloques_str);

    string_array_destroy(bloques_array);
    free(joined);
    free(bloques_str);

    config_save(hash_index);
    config_destroy(hash_index);
    list_destroy_and_destroy_elements(lista_hashes, free);

    // Actualizamos el estado a COMMITED en metadata.config
    config_set_value(metadata, "ESTADO", "COMMITED");
    config_save(metadata);
    config_destroy(metadata);

    pthread_mutex_unlock(&mutex_fs);

    log_info(logger, "## %d - Commit de File:Tag %s:%s", id_query, nombre_file, nombre_tag);
    return OPERACION_OK;
}

int escribir_bloque(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, int block_size, int fs_size, t_bitarray* bitmap, char* nombre_file, char* nombre_tag, int nro_bloque, char* datos) {
    char path[1024];

    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    snprintf(path, sizeof(path), "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    snprintf(path, sizeof(path), "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return -1;
    }

    if (string_equals_ignore_case(config_get_string_value(metadata, "ESTADO"), "COMMITED")) {
        config_destroy(metadata);
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Escritura no permitida en %s:%s - Estado COMMITED",
                  nombre_file, nombre_tag);
        return ERROR_ESCRITURA_NO_PERMITIDA;
    }

    if (nro_bloque * block_size >= config_get_int_value(metadata, "TAMAÑO")) {
        config_destroy(metadata);
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Escritura fuera de límite en %s:%s - Bloque %d",
                  nombre_file, nombre_tag, nro_bloque);
        return ERROR_ESCRITURA_FUERA_LIMITE;
    }

    char** bloques_array = config_get_array_value(metadata, "BLOCKS");

    char path_bloque[1024];
    snprintf(path_bloque, sizeof(path_bloque), "%s/files/%s/%s/logical_blocks/%06d.dat",
            punto_montaje_global, nombre_file, nombre_tag, nro_bloque);

    // Reservar bloque fisico si el bloque aun no fue escrito (ya que todos los bloques logicos apuntan al bloque 0)
    // Verificar a qué bloque físico apunta el link
    int bloque_fisico_actual = atoi(bloques_array[nro_bloque]);

    if (bloque_fisico_actual == 0) {
        log_debug(logger, "## El bloque lógico %d de %s:%s apunta al bloque físico 0, se reserva uno nuevo",
                  nro_bloque, nombre_file, nombre_tag);
        // Buscar en el bitmap un bloque libre:
        pthread_mutex_lock(&mutex_bitmap);
        int encontre = 0;
        for (int i = 0; i < bitarray_get_max_bit(bitmap); i++) {
            if (!bitarray_test_bit(bitmap, i)) {
                encontre = 1;
                // Marcar el bloque como usado
                bitarray_set_bit(bitmap, i);
                msync(bitmap->bitarray, bitarray_get_max_bit(bitmap)/8, MS_SYNC);
                log_info(logger, "## %d - Bloque Físico Reservado - Número de Bloque: %d", id_query, i);
                // Cambiar el hardlink del bloque lógico al bloque físico reservado

                unlink(path_bloque);
                log_info(logger, "## %d - %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d",
                         id_query, nombre_file, nombre_tag, nro_bloque, bloque_fisico_actual);

                char path_bloque_fisico[1024];
                snprintf(path_bloque_fisico, sizeof(path_bloque_fisico), "%s/physical_blocks/block%04d.dat", punto_montaje_global, i);
                if (link(path_bloque_fisico, path_bloque) == -1) {
                    pthread_mutex_unlock(&mutex_bitmap);
                    pthread_mutex_unlock(&mutex_fs);
                    log_error(logger, "## Error creando hard link %s -> %s: %s",
                              path_bloque, path_bloque_fisico, strerror(errno));
                    return -1;
                }
                char* old = string_array_replace(bloques_array, nro_bloque, string_itoa(i));
                free(old);

                log_info(logger, "## %d - %s:%s Se agregó el hard link del bloque lógico %d al bloque físico %d",
                         id_query, nombre_file, nombre_tag, nro_bloque, i);
                break;
            }
        }
        if (!encontre) {
            pthread_mutex_unlock(&mutex_bitmap);
            pthread_mutex_unlock(&mutex_fs);
            log_error(logger, "## Error: No hay bloques físicos libres para escribir el bloque lógico %d de %s:%s",
                      nro_bloque, nombre_file, nombre_tag);
            string_array_destroy(bloques_array);
            return ERROR_ESPACIO_INSUFICIENTE;
        }
        pthread_mutex_unlock(&mutex_bitmap);
    } else {
        char path_bloque_fisico[1024];
        snprintf(path_bloque_fisico, sizeof(path_bloque_fisico),
                "%s/physical_blocks/block%04d.dat",
                punto_montaje_global, bloque_fisico_actual);

        struct stat st;
        if (stat(path_bloque_fisico, &st) == -1) {
            pthread_mutex_unlock(&mutex_fs);
            log_error(logger, "## Error obteniendo stat del bloque físico %d", bloque_fisico_actual);
            return -1;
        }

        if (st.st_nlink > 1) {
            // BLOQUE COMPARTIDO: reservamos un bloque fisico nuevo
            log_debug(logger, "## El bloque físico %d tiene %ld links: Está compartido.", bloque_fisico_actual, st.st_nlink);

            // Reservar nuevo bloque físico
            pthread_mutex_lock(&mutex_bitmap);
            int nuevo_bloque = -1;

            for (int i = 0; i < bitarray_get_max_bit(bitmap); i++) {
                if (!bitarray_test_bit(bitmap, i)) {
                    bitarray_set_bit(bitmap, i);
                    msync(bitmap->bitarray, bitarray_get_max_bit(bitmap)/8, MS_SYNC);
                    nuevo_bloque = i;
                    break;
                }
            }
            pthread_mutex_unlock(&mutex_bitmap);

            if (nuevo_bloque == -1) {
                pthread_mutex_unlock(&mutex_fs);
                string_array_destroy(bloques_array);
                log_error(logger, "## Error: No hay bloques físicos libres para escribir el bloque lógico %d de %s:%s",
                        nro_bloque, nombre_file, nombre_tag);
                return ERROR_ESPACIO_INSUFICIENTE;
            }

            // Copiar el contenido del bloque original
            char path_nuevo_fisico[1024];
            snprintf(path_nuevo_fisico, sizeof(path_nuevo_fisico), "%s/physical_blocks/block%04d.dat", punto_montaje_global, nuevo_bloque);

            // Reemplazar hardlink lógico
            unlink(path_bloque);
            log_info(logger, "## %d - %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d",
                            id_query, nombre_file, nombre_tag, nro_bloque, bloque_fisico_actual);
            link(path_nuevo_fisico, path_bloque);
            log_info(logger, "## %d - %s:%s Se agregó el hard link del bloque lógico %d al bloque físico %d",
                         id_query, nombre_file, nombre_tag, nro_bloque, nuevo_bloque);

            // Actualizar metadata
            char* old = string_array_replace(bloques_array, nro_bloque, string_itoa(nuevo_bloque));
            free(old);

            bloque_fisico_actual = nuevo_bloque;
        }
    }

    char* joined = string_array_join_with(bloques_array, ","); // "17,2,5,10,8"

    char* bloques_str = string_from_format("[%s]", joined); // "[17,2,5,10,8]"

    config_set_value(metadata, "BLOCKS", bloques_str);
    config_save(metadata);
    config_destroy(metadata);
    log_debug(logger, "## Metadata actualizado de %s:%s - Nuevos bloques: %s",
              nombre_file, nombre_tag, bloques_str);
    free(joined);
    free(bloques_str);

    string_array_destroy(bloques_array);

    FILE* f = fopen(path_bloque, "r+b");
    if (!f) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo bloque físico %d: %s", nro_bloque, strerror(errno));
        return ERROR_FILE_INEXISTENTE;
    }

    // Sobrescribe desde el inicio
    fseek(f, 0, SEEK_SET);
    size_t escritos = fwrite(datos, 1, block_size, f);
    fclose(f);

    pthread_mutex_unlock(&mutex_fs);

    if (escritos != block_size) {
        log_error(logger, "## Error escribiendo bloque físico %d de %s:%s", nro_bloque, nombre_file, nombre_tag);
        return -1;
    }

    log_info(logger, "## %d - Bloque Lógico Escrito %s:%s - Número de Bloque: %d", id_query, nombre_file, nombre_tag, nro_bloque);
    return OPERACION_OK;
}

int leer_bloque(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* nombre_tag, int block_size, int nro_bloque, char* contenido) {
    char path[1024];

    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    snprintf(path, sizeof(path), "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    // Verificar que el bloque esté dentro del tamaño del file
    snprintf(path, sizeof(path), "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return -1;
    }

    if (nro_bloque * block_size >= config_get_int_value(metadata, "TAMAÑO")) {
        config_destroy(metadata);
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Lectura fuera de límite en %s:%s - Bloque %d",
                  nombre_file, nombre_tag, nro_bloque);
        return ERROR_LECTURA_FUERA_LIMITE;
    }

    config_destroy(metadata);

    snprintf(path, sizeof(path), "%s/files/%s/%s/logical_blocks/%06d.dat",
            punto_montaje_global, nombre_file, nombre_tag, nro_bloque);

    FILE* f = fopen(path, "rb");
    if (!f) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo bloque lógico %d de %s:%s: %s", nro_bloque, nombre_file, nombre_tag, strerror(errno));
        return ERROR_FILE_INEXISTENTE;
    }

    // Leer datos
    size_t leidos = fread(contenido, 1, block_size, f);
    fclose(f);
    char* c = malloc(block_size + 1);
    memcpy(c, contenido, block_size);
    c[block_size] = '\0';
    log_debug(logger, "## Datos leídos del bloque lógico %d de %s:%s: %s", nro_bloque, nombre_file, nombre_tag, c);
    free(c);
    
    pthread_mutex_unlock(&mutex_fs);
    
    if (leidos == 0) {
        log_error(logger, "## Error leyendo bloque lógico %d de %s:%s: no se leyeron datos", nro_bloque, nombre_file, nombre_tag);
        return -1;
    }
    
    log_info(logger, "## %d - Bloque Lógico Leído %s:%s - Número de Bloque: %d", id_query, nombre_file, nombre_tag, nro_bloque);
    return OPERACION_OK;
}

int eliminar_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, t_bitarray* bitmap, char* nombre_file, char* nombre_tag) {
    
    char path[1024];
    
    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    snprintf(path, sizeof(path), "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    // Abrir metadata.config
    snprintf(path, sizeof(path), "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return -1;
    }

    char** bloques_array = config_get_array_value(metadata, "BLOCKS");
    // Liberar bloques físicos asociados
    for (int i = 0; bloques_array[i] != NULL; i++) {
        int bloque_fisico = atoi(bloques_array[i]);
        // Eliminar el link lógico
        char path_logico[1024];
        snprintf(path_logico, sizeof(path_logico), "%s/files/%s/%s/logical_blocks/%06d.dat",
                punto_montaje_global, nombre_file, nombre_tag, i);
        if (unlink(path_logico) == -1) {
            log_error(logger, "## Error eliminando bloque lógico %s: %s", path_logico, strerror(errno));
            continue;
        }
        log_info(logger,
                 "## %d - %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d",
                 id_query, nombre_file, nombre_tag, i, bloque_fisico);

        // Verificar si el bloque físico sigue referenciado
        char path_bloque_fisico[1024];
        snprintf(path_bloque_fisico, sizeof(path_bloque_fisico), "%s/physical_blocks/block%04d.dat", punto_montaje_global, bloque_fisico);
        struct stat st;
        if (stat(path_bloque_fisico, &st) == 0) {
            if (st.st_nlink == 1) { // ya no hay links duros restantes
                pthread_mutex_lock(&mutex_bitmap);
                bitarray_clean_bit(bitmap, bloque_fisico);
                msync(bitmap->bitarray, bitarray_get_max_bit(bitmap)/8, MS_SYNC);
                pthread_mutex_unlock(&mutex_bitmap);
                log_info(logger,
                         "## %d - Bloque Físico Liberado - Número de Bloque: %d",
                         id_query, bloque_fisico);
            }
        } else {
            log_error(logger, "## Error al hacer stat(%s): %s", path_bloque_fisico, strerror(errno));
        }
    }

    string_array_destroy(bloques_array);
    config_destroy(metadata);

    // Eliminar directorio del tag
    snprintf(path, sizeof(path), "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    limpiar_directorio(path);
    rmdir(path);

    pthread_mutex_unlock(&mutex_fs);

    log_info(logger, "## %d - Tag Eliminado %s:%s", id_query, nombre_file, nombre_tag);
    return OPERACION_OK;
}

char* string_array_join_with(char** array, char* separator) {
    char* result = string_new();
    for (int i = 0; array[i] != NULL; i++) {
        if (i > 0) string_append(&result, separator);
        string_append(&result, array[i]);
    }
    return result;
}

int clonar_tag_con_hardlinks(const char* origen, const char* destino)
{
    // Crear el directorio del tag destino
    if (mkdir(destino, 0777) != 0) {
        return -1;
    }

    // Copiar metadata.config (solo copiar, NO linkear)
    char src_meta[1024];
    char dst_meta[1024];

    snprintf(src_meta, sizeof(src_meta), "%s/metadata.config", origen);
    snprintf(dst_meta, sizeof(dst_meta), "%s/metadata.config", destino);

    if (copiar_archivo(src_meta, dst_meta) != 0) {
        return -1;
    }

    // Crear logical_blocks/ en destino
    char src_blocks[1024];
    char dst_blocks[1024];

    snprintf(src_blocks, sizeof(src_blocks), "%s/logical_blocks", origen);
    snprintf(dst_blocks, sizeof(dst_blocks), "%s/logical_blocks", destino);

    if (mkdir(dst_blocks, 0777) != 0) {
        return -1;
    }

    // Recorrer logical_blocks origen y linkear cada archivo
    DIR* dir = opendir(src_blocks);
    if (!dir) return -1;

    struct dirent* entry;
    char src_file[2048];
    char dst_file[2048];

    while ((entry = readdir(dir)) != NULL) {
        
        if (!strcmp(entry->d_name, ".") || !strcmp(entry->d_name, ".."))
            continue;

        snprintf(src_file, sizeof(src_file), "%s/%s", src_blocks, entry->d_name);
        snprintf(dst_file, sizeof(dst_file), "%s/%s", dst_blocks, entry->d_name);

        // Crear hardlink del bloque lógico
        if (link(src_file, dst_file) != 0) {
            printf("Error creando hardlink entre %s y %s\n", src_file, dst_file);
            closedir(dir);
            return -1;
        }
    }

    closedir(dir);
    return 0;
}

int copiar_archivo(const char* origen, const char* destino) {
    int fd_src = open(origen, O_RDONLY);
    if (fd_src < 0) return -1;

    int fd_dst = open(destino, O_WRONLY | O_CREAT | O_TRUNC, 0666);
    if (fd_dst < 0) {
        close(fd_src);
        return -1;
    }

    char buffer[4096];
    ssize_t bytes;
    while ((bytes = read(fd_src, buffer, sizeof(buffer))) > 0) {
        if (write(fd_dst, buffer, bytes) != bytes) {
            close(fd_src);
            close(fd_dst);
            return -1;
        }
    }

    close(fd_src);
    close(fd_dst);
    return 0;
}

void inicializar_fs(int fresh_start, char* punto_montaje, int fs_size, int block_size, t_bitarray** bitmap, void** bitmap_ptr, t_log* logger)
{
    char path[1024];
    int n_bloques = fs_size / block_size;
    size_t bitmap_bytes = (n_bloques + 7) / 8;

    if (fresh_start) {
        log_debug(logger, "## Inicializando File System desde cero en %s", punto_montaje);

        // Limpiar directorio existente primero
        limpiar_fs(punto_montaje, logger);
        log_debug(logger, "## Directorio %s limpiado para fresh start", punto_montaje);

        // Crear estructura de directorios
        snprintf(path, sizeof(path), "%s/physical_blocks", punto_montaje);
        mkdir(path, 0777);

        // Crear bloques físicos
        log_debug(logger, "## Creando %d bloques físicos de tamaño %d bytes", n_bloques, block_size);

        // Primero creamos el bloque 0 y lo llenamos de '0's
        char bloque0_path[2048];
        snprintf(bloque0_path, sizeof(bloque0_path), "%s/block0000.dat", path);
        char* bloque = malloc(block_size);
        memset(bloque, '0', block_size); // cada byte será '0'

        FILE* f = fopen(bloque0_path, "wb");
        if (!f) {
            perror("fopen");
            free(bloque);
            return;
        }

        fwrite(bloque, 1, block_size, f);
        fclose(f);
        log_debug(logger, "## Bloque 0 creado. Contenido: %.*s", block_size, bloque);
        free(bloque);

        for (int i = 1; i < n_bloques; i++) {
            char bloque_path[2048];
            snprintf(bloque_path, sizeof(bloque_path), "%s/block%04d.dat", path, i);
            
            int fd_bloque = open(bloque_path, O_CREAT | O_RDWR | O_TRUNC, 0666);
            if (fd_bloque < 0) {
                log_error(logger, "Error creando bloque %s: %s", bloque_path, strerror(errno));
                abort();
            }

            // Asegura que el bloque tenga el tamaño correcto
            ftruncate(fd_bloque, block_size);
            close(fd_bloque);
        }
        log_debug(logger, "## %d bloques físicos creados en %s", n_bloques, path);

        snprintf(path, sizeof(path), "%s/files", punto_montaje);
        mkdir(path, 0777);
        log_debug(logger, "## Directorio 'files' creado");

        // Crear archivo de índices de hashes
        snprintf(path, sizeof(path), "%s/blocks_hash_index.config", punto_montaje);
        int fd_index = open(path, O_CREAT | O_RDWR | O_TRUNC, 0666);
        if (fd_index < 0) {
            log_error(logger, "## Error creando blocks_hash_index.config: %s", strerror(errno));
            abort();
        }
        close(fd_index);
        log_debug(logger, "## Archivo blocks_hash_index.config inicializado vacío");

        // Inicializar bitmap
        snprintf(path, sizeof(path), "%s/bitmap.bin", punto_montaje);
        int fd_bitmap = open(path, O_CREAT | O_RDWR, 0666);
        if (fd_bitmap < 0) {
            log_error(logger, "Error creando bitmap.bin: %s", strerror(errno));
            abort();
        }

        ftruncate(fd_bitmap, bitmap_bytes);
        log_debug(logger, "## Archivo bitmap.bin creado con tamaño %zu bytes", bitmap_bytes);

        *bitmap_ptr = mmap(NULL, bitmap_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_bitmap, 0);
        if (*bitmap_ptr == MAP_FAILED) {
            log_error(logger, "Error en mmap bitmap.bin: %s", strerror(errno));
            close(fd_bitmap);
            abort();
        }
        log_debug(logger, "## Mmap de bitmap.bin exitoso");

        *bitmap = bitarray_create_with_mode(*bitmap_ptr, bitmap_bytes, LSB_FIRST);
        log_debug(logger, "## Bitarray de bitmap.bin creado con %d entradas", n_bloques);

        // Inicializar todos los bloques como libres
        for (int i = 0; i < n_bloques; i++) {
            bitarray_clean_bit(*bitmap, i);
        }
        log_debug(logger, "## Bitmap inicializado: todos los bloques libres");

        // Reservar bloque 0 para initial_file
        bitarray_set_bit(*bitmap, 0);
        log_debug(logger, "## Bloque 0 reservado para initial_file");

        msync(*bitmap_ptr, bitmap_bytes, MS_SYNC);
        log_debug(logger, "## Bitmap sincronizado con disco");
        close(fd_bitmap);

        // Crear el initial_file con el Tag BASE
        snprintf(path, sizeof(path), "%s/files/initial_file", punto_montaje);
        mkdir(path, 0777);
        log_debug(logger, "## Directorio initial_file creado");
        snprintf(path, sizeof(path), "%s/files/initial_file/BASE", punto_montaje);
        mkdir(path, 0777);
        log_debug(logger, "## Directorio BASE creado dentro de initial_file");
        snprintf(path, sizeof(path), "%s/files/initial_file/BASE/logical_blocks", punto_montaje);
        mkdir(path, 0777);
        log_debug(logger, "## Directorio logical_blocks creado dentro de BASE");

        // Crear hard link al bloque físico 0
        char path_block[1024];
        snprintf(path_block, sizeof(path_block), "%s/physical_blocks/block0000.dat", punto_montaje);
        char path_link[1024];
        snprintf(path_link, sizeof(path_link), "%s/files/initial_file/BASE/logical_blocks/000000.dat", punto_montaje);
        link(path_block, path_link);
        log_debug(logger, "## Hard link creado del bloque lógico 0 del initial_file al bloque físico 0");

        // Crear metadata.config
        snprintf(path, sizeof(path), "%s/files/initial_file/BASE/metadata.config", punto_montaje);
        FILE* fmeta = fopen(path, "w");
        if (!fmeta) {
            log_error(logger, "No se pudo crear metadata.config: %s", strerror(errno));
            abort();
        }
        fclose(fmeta);

        t_config* metadata = config_create(path);
        if (!metadata) {
            log_error(logger, "Error al crear config para metadata.config");
            abort();
        }

        config_set_value(metadata, "TAMAÑO", "0");
        config_set_value(metadata, "BLOCKS", "[0]");
        config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");
        config_save(metadata);
        config_destroy(metadata);
        log_debug(logger, "## metadata.config del initial_file creado");
    } else {
        log_debug(logger, "## Levantando File System existente en %s", punto_montaje);

        snprintf(path, sizeof(path), "%s/bitmap.bin", punto_montaje);
        int fd_bitmap = open(path, O_RDWR, 0666);
        if (fd_bitmap < 0) {
            log_error(logger, "## No se pudo abrir bitmap.bin: %s", strerror(errno));
            abort();
        }

        *bitmap_ptr = mmap(NULL, bitmap_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_bitmap, 0);
        if (*bitmap_ptr == MAP_FAILED) {
            log_error(logger, "## Error en mmap bitmap.bin existente: %s", strerror(errno));
            close(fd_bitmap);
            abort();
        }

        *bitmap = bitarray_create_with_mode(*bitmap_ptr, bitmap_bytes, LSB_FIRST);
        close(fd_bitmap);
    }
}

void limpiar_fs(char* punto_montaje, t_log* logger) {
    char path[512];

    // Eliminar /files
    snprintf(path, sizeof(path), "%s/files", punto_montaje);
    if (access(path, F_OK) == 0) {
        log_debug(logger, "Eliminando directorio: %s", path);
        limpiar_directorio(path);  // usa la función recursiva que ya tenés
        rmdir(path);
    }

    // Eliminar /physical_blocks
    snprintf(path, sizeof(path), "%s/physical_blocks", punto_montaje);
    if (access(path, F_OK) == 0) {
        log_debug(logger, "Eliminando directorio: %s", path);
        limpiar_directorio(path);
        rmdir(path);
    }

    // Eliminar bitmap.bin
    snprintf(path, sizeof(path), "%s/bitmap.bin", punto_montaje);
    if (remove(path) == 0)
        log_debug(logger, "Archivo eliminado: %s", path);

    // Eliminar blocks_hash_index.config
    snprintf(path, sizeof(path), "%s/blocks_hash_index.config", punto_montaje);
    if (remove(path) == 0)
        log_debug(logger, "Archivo eliminado: %s", path);
}

int limpiar_directorio(char* path)
{
    DIR* dir = opendir(path);
    if (!dir) return -1;

    struct dirent* entry;
    char filepath[1024];

    while ((entry = readdir(dir)) != NULL) {
        // Ignorar . y ..
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
            continue;

        snprintf(filepath, sizeof(filepath), "%s/%s", path, entry->d_name);

        struct stat st;
        if (stat(filepath, &st) == 0) {
            if (S_ISDIR(st.st_mode)) {
                limpiar_directorio(filepath);
                rmdir(filepath);
            } else {
                remove(filepath);
            }
        }
    }

    closedir(dir);
    return 0;
}

void liberar_bitmap(t_bitarray* bitmap, void* bitmap_ptr, size_t bitmap_size)
{
    if (bitmap_ptr != NULL && bitmap_ptr != MAP_FAILED) {
        msync(bitmap_ptr, bitmap_size, MS_SYNC);
        munmap(bitmap_ptr, bitmap_size);
    }
    if (bitmap != NULL) {
        bitarray_destroy(bitmap);
    }
}
