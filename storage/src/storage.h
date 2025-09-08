#ifndef STORAGE_H
#define STORAGE_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <pthread.h>
#include <unistd.h>
#include <netdb.h>
#include <sys/socket.h>
#include <commons/config.h>
#include <commons/log.h>

// ----- Códigos de operación con los Workers -----
typedef enum {
    STORAGE_GET_BLOCK_SIZE = 1,
    STORAGE_READ_BLOCK,
    STORAGE_WRITE_BLOCK,
    STORAGE_DELETE_BLOCK
} op_code;

// ----- Variables globales -----
extern t_log* logger;
extern int block_size;

// ----- Funciones -----
t_log* iniciar_logger(t_log_level log_level);
t_config* iniciar_config(char* archivo_config);
int iniciar_servidor(char* puerto);
void* atender_worker(void* arg);

// Inicializar el File System
void inicializar_fs(char* punto_montaje, bool fresh_start);

#endif // STORAGE_H
