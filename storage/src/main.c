#include "storage.h"

#define NUM_ARGS 1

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

    inicializar_fs(fresh_start, punto_montaje, logger);

    int conexion_storage = iniciar_servidor(puerto_escucha, logger);

    log_debug(logger, "## Storage listo para recibir mensajes");

    int conexion_cliente = esperar_cliente(conexion_storage);

    t_list* lista_workers = list_create();

    atender_workers(conexion_cliente, block_size, logger, lista_workers);

    list_destroy_and_destroy_elements(lista_workers, liberar_cliente);
    config_destroy(superblock_config);
    terminar_programa(conexion_storage, logger, config);

    return 0;
}
void inicializar_fs(int fresh_start, char* punto_montaje, int fs_size, int block_size, t_log* logger)
{
    char path[512];
    if (fresh_start) {
        log_info(logger, "Inicializando File System desde cero en %s", punto_montaje);

        sprintf(path, "%s/physical_blocks", punto_montaje);
        limpiar_directorio(path);
        mkdir(path, 0777);

        sprintf(path, "%s/files", punto_montaje);
        mkdir(path, 0777);

        // 2. Crear superblock.config
        sprintf(path, "%s/superblock.config", punto_montaje);
        FILE* sb = fopen(path, "w+");
        if (!sb) {
            log_error(logger, "Error creando superblock.config: %s", strerror(errno));
            return;
        }
        fprintf(sb, "FS_SIZE=%d\nBLOCK_SIZE=%d\n", fs_size, block_size);
        fclose(sb);

        // 3. Crear bitmap.bin inicializado en 0
        sprintf(path, "%s/bitmap.bin", punto_montaje);
        int fd_bitmap = open(path, O_CREAT | O_RDWR, 0666);
        if (fd_bitmap < 0) {
            log_error(logger, "Error creando bitmap.bin: %s", strerror(errno));
            return;
        }
        int n_bloques = fs_size / block_size;
        size_t bitmap_bytes = (n_bloques + 7) / 8;
        ftruncate(fd_bitmap, bitmap_bytes);

        void* bitmap_ptr = mmap(NULL, bitmap_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd_bitmap, 0);
        if (bitmap_ptr == MAP_FAILED) {
            log_error(logger, "Error en mmap bitmap.bin: %s", strerror(errno));
            close(fd_bitmap);
            return;
        }
        memset(bitmap_ptr, 0, bitmap_bytes);  // todos los bloques libres
        msync(bitmap_ptr, bitmap_bytes, MS_SYNC);
        munmap(bitmap_ptr, bitmap_bytes);
        close(fd_bitmap);

        // 4. Crear blocks_hash_index.config vacío
        sprintf(path, "%s/blocks_hash_index.config", punto_montaje);
        FILE* hash_index = fopen(path, "w+");
        if (!hash_index) {
            log_error(logger, "Error creando blocks_hash_index.config: %s", strerror(errno));
            return;
        }
        fclose(hash_index);

        // 5. Crear directorio y archivo initial_file con tag BASE
        sprintf(path, "%s/files/initial_file", punto_montaje);
        mkdir(path, 0777);

        sprintf(path, "%s/files/initial_file/BASE", punto_montaje);
        mkdir(path, 0777);

        sprintf(path, "%s/files/initial_file/BASE/logical_blocks", punto_montaje);
        mkdir(path, 0777);

        // metadata.config del BASE
        sprintf(path, "%s/files/initial_file/BASE/metadata.config", punto_montaje);
        FILE* meta = fopen(path, "w+");
        if (!meta) {
            log_error(logger, "Error creando metadata.config inicial: %s", strerror(errno));
            return;
        }
        fprintf(meta, "TAMANIO=%d\nESTADO=WORK_IN_PROGRESS\nBLOCKS=[0]\n", block_size);
        fclose(meta);

        // crear bloque físico 0
        sprintf(path, "%s/physical_blocks/block%04d.dat", punto_montaje, 0);
        FILE* block0 = fopen(path, "w+b");
        if (!block0) {
            log_error(logger,"Error creando bloque");
            abort();
        }
        ftruncate(fd_block0, block_size);
        close(fd_block0);

        // hard link lógico al bloque físico
        char link_path[512];
        sprintf(link_path, "%s/files/initial_file/BASE/logical_blocks/000000.dat", punto_montaje);
        link(path, link_path);

        log_info(logger, "FS inicializado correctamente en modo FRESH_START");
    } else {
        log_info(logger, "Levantando File System existente en %s", punto_montaje);
        // acá en el Check 2 todavía no hace falta leer estructuras
    }
}
int limpiar_directorio(const char* path) {
    DIR* dir = opendir(path);
    if (!dir) return -1;  // no existe o no se pudo abrir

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
                // Si es un directorio -> limpiar recursivamente y luego borrarlo
                limpiar_directorio(filepath);
                rmdir(filepath);
            } else {
                // Si es archivo -> borrarlo
                remove(filepath);
            }
        }
    }

    closedir(dir);
    return 0;
}
void atender_workers(int conexion_cliente, int block_size, t_log* logger, t_list* lista_clientes)
{
    int cod_op = recibir_operacion(conexion_cliente);
    
    int id_worker = recibir_int(conexion_cliente);

    t_worker* worker = malloc(sizeof(t_worker));
    worker->id_worker = id_worker;
    worker->id_query = -1;

    t_cliente* cliente = malloc(sizeof(t_cliente));
    cliente->conexion = conexion_cliente;
    cliente->modulo = MODULO_WORKER;
    cliente->info = worker;

    list_add(lista_clientes, cliente);

    log_info(logger, "## Se conecta el Worker %d - Cantidad de Workers: %d", id_worker, list_size(lista_clientes));

    enviar_int(block_size, conexion_cliente);

    char buffer[1];
    int status = recv(conexion_cliente, buffer, sizeof(buffer), 0);

    if (status == 0) {
        list_remove_element(lista_clientes, cliente);
        log_info(logger, "## Se desconecta el Worker %d - Cantidad de Workers: %d",
                        id_worker, list_size(lista_clientes));

        liberar_cliente(cliente);
    } else if (status == -1) {
        // Error de conexión
        log_error(logger, "## Ocurrio un error desconocido; llego un mensaje de error del Worker");
        liberar_cliente(cliente);
    }
}
