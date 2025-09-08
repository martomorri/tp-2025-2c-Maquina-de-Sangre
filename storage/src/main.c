#define _POSIX_C_SOURCE 200112L   // Necesario para struct addrinfo en glibc

#include "storage.h"

t_log* logger;
int block_size;

t_log* iniciar_logger(t_log_level log_level) {
    return log_create("storage.log", "Modulo Storage", true, log_level);
}

t_config* iniciar_config(char* archivo_config) {
    return config_create(archivo_config);
}

int iniciar_servidor(char* puerto) {
    struct addrinfo hints, *servinfo;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE; // Escuchar en cualquier IP

    if (getaddrinfo(NULL, puerto, &hints, &servinfo) != 0) {
        perror("getaddrinfo");
        exit(EXIT_FAILURE);
    }

    int socket_servidor = socket(servinfo->ai_family, servinfo->ai_socktype, servinfo->ai_protocol);
    if (socket_servidor == -1) {
        perror("socket");
        exit(EXIT_FAILURE);
    }

    if (bind(socket_servidor, servinfo->ai_addr, servinfo->ai_addrlen) == -1) {
        perror("bind");
        close(socket_servidor);
        exit(EXIT_FAILURE);
    }

    listen(socket_servidor, SOMAXCONN);
    freeaddrinfo(servinfo);

    return socket_servidor;
}

void* atender_worker(void* arg) {
    int socket_worker = *(int*) arg;
    free(arg);

    log_info(logger, "Nuevo Worker conectado");

    // Esperar handshake (dos enteros: módulo e id_worker)
    int modulo;
    int id_worker;
    if (recv(socket_worker, &modulo, sizeof(int), 0) <= 0 ||
        recv(socket_worker, &id_worker, sizeof(int), 0) <= 0) {
        log_error(logger, "Fallo en handshake con Worker");
        close(socket_worker);
        pthread_exit(NULL);
    }

    log_info(logger, "Handshake recibido. Módulo: %d, ID Worker: %d", modulo, id_worker);

    // Loop para atender pedidos del Worker
    while (1) {
        op_code codigo;
        if (recv(socket_worker, &codigo, sizeof(op_code), 0) <= 0) {
            log_warning(logger, "Worker desconectado");
            close(socket_worker);
            pthread_exit(NULL);
        }

        switch (codigo) {
            case STORAGE_GET_BLOCK_SIZE:
                send(socket_worker, &block_size, sizeof(int), 0);
                log_info(logger, "Enviado block_size=%d al Worker %d", block_size, id_worker);
                break;

            default:
                log_warning(logger, "Operación desconocida recibida");
                break;
        }
    }
}

void inicializar_fs(char* punto_montaje, bool fresh_start) {
    if (fresh_start) {
        log_info(logger, "Inicializando File System en %s (modo FRESH_START)", punto_montaje);
        // TODO: crear directorios y archivos base
    } else {
        log_info(logger, "Levantando File System existente en %s", punto_montaje);
        // TODO: leer estructuras ya existentes
    }
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        printf("Uso: %s <config>\n", argv[0]);
        return EXIT_FAILURE;
    }

    t_config* config = iniciar_config(argv[1]);
    if (config == NULL) {
        printf("No se pudo leer config\n");
        return EXIT_FAILURE;
    }

    // Leer valores del config
    int puerto_escucha = config_get_int_value(config, "PUERTO_ESCUCHA");
    bool fresh_start = strcmp(config_get_string_value(config, "FRESH_START"), "TRUE") == 0;
    char* punto_montaje = config_get_string_value(config, "PUNTO_MONTAJE");
    int retardo_op = config_get_int_value(config, "RETARDO_OPERACION");
    int retardo_bloque = config_get_int_value(config, "RETARDO_ACCESO_BLOQUE");
    block_size = config_get_int_value(config, "BLOCK_SIZE");  // si lo agregás al config
    t_log_level log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

    logger = iniciar_logger(log_level);

    inicializar_fs(punto_montaje, fresh_start);

    // Convertir puerto a string para getaddrinfo
    char puerto_str[10];
    sprintf(puerto_str, "%d", puerto_escucha);

    int server_fd = iniciar_servidor(puerto_str);
    log_info(logger, "Storage escuchando en puerto %d", puerto_escucha);

    while (1) {
        int socket_worker = accept(server_fd, NULL, NULL);
        if (socket_worker == -1) {
            perror("accept");
            continue;
        }

        int* nuevo_socket = malloc(sizeof(int));
        *nuevo_socket = socket_worker;

        pthread_t hilo;
        pthread_create(&hilo, NULL, atender_worker, nuevo_socket);
        pthread_detach(hilo);
    }

    config_destroy(config);
    log_destroy(logger);
    return 0;
}
