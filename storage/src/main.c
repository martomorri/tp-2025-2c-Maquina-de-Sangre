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

    int fs_size, block_size;

    puerto_escucha = config_get_string_value(config, "PUERTO_ESCUCHA");
    fresh_start = strcmp(config_get_string_value(config, "FRESH_START"), "TRUE");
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
		abort();
	}

    t_bitarray* bitmap;
    void* bitmap_ptr;

    inicializar_fs(fresh_start, punto_montaje, fs_size, block_size, bitmap, bitmap_ptr, logger);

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
        parametros->block_size = block_size;
        parametros->retardo_operacion = retardo_operacion;
        parametros->retardo_acceso_bloque = retardo_acceso_bloque;
        parametros->punto_montaje = punto_montaje;
        parametros->bitmap = bitmap;

        pthread_create(&thread, NULL, (void*) atender_worker, parametros);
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

void atender_worker(void* arg)
{
    t_conexion* parametros = (t_conexion*) arg;
    int conexion_cliente = parametros->conexion;
    t_log* logger = parametros->logger;
    t_list* lista_clientes = parametros->lista_clientes;
    int block_size = parametros->block_size;
    int retardo_operacion = parametros->retardo_operacion;
    int retardo_acceso_bloque = parametros->retardo_acceso_bloque;
    char* punto_montaje = parametros->punto_montaje;
    t_bitarray* bitmap = parametros->bitmap;

    int id_worker = recibir_int(conexion_cliente);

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

    while (1) {
        int cod_op = recibir_operacion(conexion_cliente);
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
            t_operacion operacion = *(t_operacion*) list_get(paquete, 0);

            switch (operacion) {
                case CREAR_ARCHIVO:
                    log_debug(logger, "## Worker %d solicita CREAR_ARCHIVO", id_worker);
                    char* nombre_file = list_get(paquete, 1);
                    char* nombre_tag  = list_get(paquete, 2);
                    int tamaño = *(int*) list_get(paquete, 3);
                    usleep(retardo_operacion * 1000);
                    int respuesta = crear_file_tag(worker->id_query, conexion_cliente, logger, punto_montaje, nombre_file, nombre_tag, tamanio);
                    enviar_int(conexion_cliente, respuesta);
                    break;
    
                case TRUNCAR_ARCHIVO:
                    log_debug(logger, "## Worker %d solicita TRUNCAR_ARCHIVO", id_worker);
                    char* nombre_file = list_get(paquete, 1);
                    char* nombre_tag  = list_get(paquete, 2);
                    int nuevo_tamanio = *(int*) list_get(paquete, 3);
                    usleep(retardo_operacion * 1000);
                    int respuesta = truncar_file_tag(worker->id_query, conexion_cliente, logger, punto_montaje, block_size, bitmap, nombre_file, nombre_tag, nuevo_tamanio);
                    enviar_int(conexion_cliente, respuesta);
                    break;
    
                    
                case CREAR_TAG:
                    log_debug(logger, "## Worker %d solicita CREAR_TAG", id_worker);
                    char* nombre_file = list_get(paquete, 1);
                    char* tag_origen  = list_get(paquete, 2);
                    char* tag_destino = list_get(paquete, 3);
                    usleep(retardo_operacion * 1000);
                    int respuesta = crear_tag(worker->id_query, conexion_cliente, logger, punto_montaje, nombre_file, tag_origen, tag_destino);
                    enviar_int(conexion_cliente, respuesta);
                    break;
                    
                case COMMIT_TAG:
                    log_debug(logger, "## Worker %d solicita COMMIT_TAG", id_worker);
                    // TODO
                    enviar_int(conexion_cliente, OPERACION_OK);
                    break;
    
                case ESCRIBIR_BLOQUE:
                    log_debug(logger, "## Worker %d solicita ESCRIBIR_BLOQUE", id_worker);
                    // TODO
                    enviar_int(conexion_cliente, OPERACION_OK);
                    break;
    
                case LEER_BLOQUE:
                    log_debug(logger, "## Worker %d solicita LEER_BLOQUE", id_worker);
                    // TODO
                    enviar_int(conexion_cliente, OPERACION_OK);
                    break;
                    
                case ELIMINAR_ARCHIVO:
                    log_debug(logger, "## Worker %d solicita ELIMINAR_ARCHIVO", id_worker);
                    // TODO
                    enviar_int(conexion_cliente, OPERACION_OK);
                    break;

                default:
                    log_warning(logger, "## Worker %d envió operación desconocida (%d)", id_worker, cod_op);
                    break;
            }
            // Liberar paquete recibido
            list_destroy_and_destroy_elements(paquete, free);
        }

    }
}

// OPERACIONES

int crear_file_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* nombre_tag, int tamaño) {
    // Crear estructura de carpetas
    char path[512];

    pthread_mutex_lock(&mutex_fs);

    // /files/<nombre_file>
    sprintf(path, "%s/files/%s", punto_montaje_global, nombre_file);
    if (!access(path, F_OK)) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: El File %s ya existe", nombre_file);
        free(nombre_file);
        free(nombre_tag);
        return ERROR_FILE_PREEXISTENTE;
    } else {
        mkdir(path, 0777);
    
        // /files/<nombre_file>/<nombre_tag>
        sprintf(path, "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
        if (!access(path, F_OK)) {
            pthread_mutex_unlock(&mutex_fs);
            log_error(logger, "## Error: El Tag %s ya existe en el File %s", nombre_tag, nombre_file);
            free(nombre_file);
            free(nombre_tag);
            return ERROR_TAG_PREEXISTENTE;
        } else {
            mkdir(path, 0777);
        
            // /files/<nombre_file>/<nombre_tag>/logical_blocks
            sprintf(path, "%s/files/%s/%s/logical_blocks", punto_montaje_global, nombre_file, nombre_tag);
            mkdir(path, 0777);
        
            // Crear metadata.config
            sprintf(path, "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
            t_config* metadata = config_create(path);
        
            config_set_value(metadata, "TAMAÑO", string_itoa(tamaño));
            config_set_value(metadata, "BLOCKS", "[]");
            config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");
            config_save(metadata);
            config_destroy(metadata);
        
            pthread_mutex_unlock(&mutex_fs);
        
            log_info(logger, "## %d - File Creado %s:%s", id_query, nombre_file, nombre_tag);
        }
    }
    
    free(nombre_file);
    free(nombre_tag);

    return OPERACION_OK;
}

// Revisar cuando se sepa bien la teoria de FS
int truncar_file_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, int block_size, t_bitarray* bitmap_global, char* nombre_file, char* nombre_tag, int nuevo_tamaño) {
    pthread_mutex_lock(&mutex_fs);

    char path[512];
    sprintf(path, "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);

    // Validar que el file exista
    sprintf(path, "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    sprintf(path, "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    // Abrir metadata.config
    sprintf(path, "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return ERROR_FILE_INEXISTENTE;
    }

    int tamaño_actual = config_get_int_value(metadata, "TAMAÑO");

    int bloques_actuales = (tamaño_actual + block_size - 1) / block_size;
    int bloques_necesarios = (nuevo_tamaño + block_size - 1) / block_size;

    log_debug(logger, "## Truncando %s:%s de %d a %d bytes (%d -> %d bloques)",
              nombre_file, nombre_tag, tamaño_actual, nuevo_tamaño,
              bloques_actuales, bloques_necesarios);

    // AGRANDAR: agregar hardlinks al bloque 0
    if (bloques_necesarios > bloques_actuales) {
        for (int i = bloques_actuales; i < bloques_necesarios; i++) {
            char path_block[512];
            sprintf(path_block, "%s/physical_blocks/block0000.dat", punto_montaje_global);

            char path_link[512];
            sprintf(path_link, "%s/files/%s/%s/logical_blocks/%06d.dat",
                    punto_montaje_global, nombre_file, nombre_tag, i);

            if (link(path_block, path_link) == -1) {
                log_error(logger, "## Error creando hard link %s -> %s: %s",
                          path_link, path_block, strerror(errno));
                config_destroy(metadata);
                pthread_mutex_unlock(&mutex_fs);
                return -1;
            }

            // LOG OBLIGATORIO: Hard Link Agregado
            log_info(logger,
                     "## %d - %s:%s Se agregó el hard link del bloque lógico %d al bloque físico 0",
                     id_query, nombre_file, nombre_tag, i);
        }
    }

    // ACHICAR: eliminar hardlinks sobrantes
    if (bloques_necesarios < bloques_actuales) {
        for (int i = bloques_actuales - 1; i >= bloques_necesarios; i--) {
            char path_logical[512];
            sprintf(path_logical, "%s/files/%s/%s/logical_blocks/%06d.dat",
                    punto_montaje_global, nombre_file, nombre_tag, i);

            // Obtener a qué bloque físico apunta el link
            char path_real[512];
            ssize_t len = readlink(path_logical, path_real, sizeof(path_real) - 1);
            if (len != -1)
                path_real[len] = '\0';
            else {
                log_error(logger, "## No se pudo leer link %s: %s", path_logical, strerror(errno));
                continue;
            }

            // Obtener número del bloque físico
            int bloque_fisico = extraer_numero_bloque(path_real);

            // Eliminar el link lógico
            if (unlink(path_logical) == -1) {
                log_error(logger, "## Error eliminando bloque lógico %s: %s", path_logical, strerror(errno));
                continue;
            }

            // LOG OBLIGATORIO: Hard Link Eliminado
            log_info(logger,
                     "## %d - %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d",
                     id_query, nombre_file, nombre_tag, i, bloque_fisico);

            // Verificar si el bloque físico sigue referenciado
            struct stat st;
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
                log_error(logger, "## Error al hacer stat(%s): %s", path_real, strerror(errno));
            }
        }
    }

    // Actualizar metadata
    char* tamaño_str = string_itoa(nuevo_tamaño);
    config_set_value(metadata, "TAMAÑO", tamaño_str);
    free(tamaño_str);
    config_save(metadata);
    config_destroy(metadata);

    pthread_mutex_unlock(&mutex_fs);

    // LOG OBLIGATORIO: File Truncado
    log_info(logger, "## %d - File Truncado %s:%s - Tamaño: %d",
             id_query, nombre_file, nombre_tag, nuevo_tamaño);

    return OPERACION_OK;
}

int crear_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* tag_origen, char* tag_destino) {
    char path_origen[512];
    char path_destino[512];

    // Armar rutas
    sprintf(path_origen, "%s/files/%s/%s", punto_montaje_global, nombre_file, tag_origen);
    sprintf(path_destino, "%s/files/%s/%s", punto_montaje_global, nombre_file, tag_destino);

    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    sprintf(path_origen, "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path_origen, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag origen exista
    if (access(path_origen, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag origen %s:%s inexistente", nombre_file, tag_origen);
        return ERROR_TAG_INEXISTENTE;
    }

    // Validar que el tag destino NO exista
    if (access(path_destino, F_OK) == 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag destino %s:%s ya existe", nombre_file, tag_destino);
        return ERROR_TAG_PREEXISTENTE;
    }

    // Copiar directorio origen a destino
    if (copiar_directorio(path_origen, path_destino) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error copiando el tag %s -> %s", tag_origen, tag_destino);
        return -1;
    }

    // Modificar el metadata del tag destino
    char path_metadata[512];
    sprintf(path_metadata, "%s/metadata.config", path_destino);
    t_config* metadata = config_create(path_metadata);

    if (metadata == NULL) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata en %s", path_metadata);
        return -1;
    }

    config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");
    config_save(metadata);
    config_destroy(metadata);

    pthread_mutex_unlock(&mutex_fs);

    log_info(logger, "## %d - Tag creado %s:%s", id_query, nombre_file, tag_destino);
    return OPERACION_OK;
}

int commit_tag(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* nombre_tag) {
    // TODO
    log_info(logger, "## %d - Commit realizado %s:%s", id_query, nombre_file, nombre_tag);
    return OPERACION_OK;
}

int escribir_bloque(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, int block_size, char* nombre_file, char* nombre_tag, int nro_bloque, char* datos) {
    char path[512];
    
    if (strlen(datos)+1 > block_size) return ERROR_OPERACION_FUERA_LIMITE;

    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    sprintf(path, "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    sprintf(path, "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    sprintf(path, "%s/files/%s/%s/metadata.config", punto_montaje_global, nombre_file, nombre_tag);
    t_config* metadata = config_create(path);
    if (!metadata) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo metadata de %s:%s", nombre_file, nombre_tag);
        return -1;
    }

    if (string_equals_ignore_case(config_get_string_value(metadata, "ESTADO"), "COMMITED") == 0) {
        config_destroy(metadata);
        pthread_mutex_unlock(&mutex_fs);
        return ERROR_ESCRITURA_NO_PERMITIDA;
    }

    char path_bloque[512];
    sprintf(path, "%s/files/%s/%s/logical_blocks/%06d.dat",
            punto_montaje_global, nombre_file, nombre_tag, nro_bloque);

    FILE* f = fopen(path_bloque, "r+b");
    if (!f) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error abriendo bloque físico %d: %s", nro_bloque, strerror(errno));
        return ERROR_FILE_INEXISTENTE;
    }

    // Sobrescribe desde el inicio
    fseek(f, 0, SEEK_SET);
    size_t escritos = fwrite(datos, 1, strlen(datos)+1, f);
    fclose(f);

    pthread_mutex_unlock(&mutex_fs);

    if (escritos != strlen(datos)+1) {
        log_error(logger, "## Error escribiendo bloque físico %d: solo se escribieron %zu bytes", nro_bloque, escritos);
        return -1;
    }

    log_info(logger, "## %d - Bloque Lógico Escrito %s:%s - Número de Bloque: %d", id_query, nombre_file, nombre_tag, nro_bloque);
    return OPERACION_OK;
}

int leer_bloque(int id_query, int conexion_cliente, t_log* logger, char* punto_montaje_global, char* nombre_file, char* nombre_tag, int block_size, int nro_bloque, char* contenido) {
    char path[512];

    pthread_mutex_lock(&mutex_fs);

    // Validar que el file exista
    sprintf(path, "%s/files/%s", punto_montaje_global, nombre_file);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: File %s inexistente", nombre_file);
        return ERROR_FILE_INEXISTENTE;
    }

    // Validar que el tag exista
    sprintf(path, "%s/files/%s/%s", punto_montaje_global, nombre_file, nombre_tag);
    if (access(path, F_OK) != 0) {
        pthread_mutex_unlock(&mutex_fs);
        log_error(logger, "## Error: Tag %s:%s inexistente", nombre_file, nombre_tag);
        return ERROR_TAG_INEXISTENTE;
    }

    sprintf(path, "%s/files/%s/%s/logical_blocks/%06d.dat",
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

    pthread_mutex_unlock(&mutex_fs);

    if (leidos == 0) {
        log_error(logger, "## Error leyendo bloque lógico %d de %s:%s: no se leyeron datos", nro_bloque, nombre_file, nombre_tag);
        return -1;
    }

    log_info(logger, "## %d - Bloque Lógico Leído %s:%s - Número de Bloque: %d", id_query, nombre_file, nombre_tag, nro_bloque);
    return OPERACION_OK;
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

int copiar_directorio(const char* origen, const char* destino) {
    mkdir(destino, 0777);

    DIR* dir = opendir(origen);
    if (!dir) return -1;

    struct dirent* entry;
    char path_origen[512], path_destino[512];

    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
            continue;

        sprintf(path_origen, "%s/%s", origen, entry->d_name);
        sprintf(path_destino, "%s/%s", destino, entry->d_name);

        struct stat st;
        stat(path_origen, &st);

        if (S_ISDIR(st.st_mode)) {
            copiar_directorio(path_origen, path_destino);
        } else {
            copiar_archivo(path_origen, path_destino);
        }
    }

    closedir(dir);
    return 0;
}

void inicializar_fs(int fresh_start, char* punto_montaje, int fs_size, int block_size, t_bitarray** bitmap, void** bitmap_ptr, t_log* logger)
{
    char path[512];
    int n_bloques = fs_size / block_size;
    size_t bitmap_bytes = (n_bloques + 7) / 8;

    if (fresh_start) {
        log_debug(logger, "## Inicializando File System desde cero en %s", punto_montaje);

        // Limpiar directorio existente primero
        limpiar_directorio(punto_montaje);

        // Crear estructura de directorios
        sprintf(path, "%s/physical_blocks", punto_montaje);
        mkdir(path, 0777);

        for (int i = 0; i < n_bloques; i++) {
            char bloque_path[512];
            sprintf(bloque_path, "%s/block%04d.dat", path, i);
            
            int fd_bloque = open(bloque_path, O_CREAT | O_RDWR | O_TRUNC, 0666);
            if (fd_bloque < 0) {
                log_error(logger, "Error creando bloque %s: %s", bloque_path, strerror(errno));
                abort();
            }

            // Asegura que el bloque tenga el tamaño correcto (relleno con ceros)
            ftruncate(fd_bloque, block_size);
            close(fd_bloque);
        }

        sprintf(path, "%s/files", punto_montaje);
        mkdir(path, 0777);

        // Crear archivo de índices de hashes
        sprintf(path, "%s/blocks_hash_index.config", punto_montaje);
        int fd_index = open(path, O_CREAT | O_RDWR | O_TRUNC, 0666);
        if (fd_index < 0) {
            log_error(logger, "## Error creando blocks_hash_index.config: %s", strerror(errno));
            abort();
        }
        close(fd_index);
        log_debug(logger, "## Archivo blocks_hash_index.config inicializado vacío");

        // Inicializar bitmap
        sprintf(path, "%s/bitmap.bin", punto_montaje);
        int fd_bitmap = open(path, O_CREAT | O_RDWR, 0666);
        if (fd_bitmap < 0) {
            log_error(logger, "Error creando bitmap.bin: %s", strerror(errno));
            abort();
        }

        ftruncate(fd_bitmap, bitmap_bytes);

        *bitmap_ptr = mmap(NULL, bitmap_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_bitmap, 0);
        if (*bitmap_ptr == MAP_FAILED) {
            log_error(logger, "Error en mmap bitmap.bin: %s", strerror(errno));
            close(fd_bitmap);
            abort();
        }

        *bitmap = bitarray_create_with_mode(*bitmap_ptr, bitmap_bytes, LSB_FIRST);

        // Inicializar todos los bloques como libres
        for (int i = 0; i < n_bloques; i++) {
            bitarray_clean_bit(*bitmap, i);
        }

        // Reservar bloque 0 para initial_file
        bitarray_set_bit(*bitmap, 0);

        msync(*bitmap_ptr, bitmap_bytes, MS_SYNC);
        close(fd_bitmap);

        // Crear el initial_file con el Tag BASE
        sprintf(path, "%s/files/initial_file", punto_montaje);
        mkdir(path, 0777);
        sprintf(path, "%s/files/initial_file/BASE", punto_montaje);
        mkdir(path, 0777);
        sprintf(path, "%s/files/initial_file/BASE/logical_blocks", punto_montaje);
        mkdir(path, 0777);

        // Crear hard link al bloque físico 0
        char path_block[512];
        sprintf(path_block, "%s/physical_blocks/block0000.dat", punto_montaje);
        char path_link[512];
        sprintf(path_link, "%s/files/initial_file/BASE/logical_blocks/000000.dat", punto_montaje);
        link(path_block, path_link);

        // Crear metadata.config
        sprintf(path, "%s/files/initial_file/BASE/metadata.config", punto_montaje);
        t_config* metadata = config_create(path);
        config_set_value(metadata, "TAMAÑO", "160");
        config_set_value(metadata, "BLOCKS", "[17,2,5,10,8]");
        config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");
        config_save(metadata);
        config_destroy(metadata);
        
    } else {
        log_debug(logger, "## Levantando File System existente en %s", punto_montaje);

        sprintf(path, "%s/bitmap.bin", punto_montaje);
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
