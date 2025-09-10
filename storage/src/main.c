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

void inicializar_fs(int fresh_start, char* punto_montaje, t_log* logger)
{
    if (fresh_start) {
        log_debug(logger, "## Inicializando File System en %s (modo FRESH_START)", punto_montaje);
        // TODO: crear directorios y archivos base
    } 
    else {
        log_debug(logger, "## Levantando File System existente en %s", punto_montaje);
        // TODO: leer estructuras ya existentes
    }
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
