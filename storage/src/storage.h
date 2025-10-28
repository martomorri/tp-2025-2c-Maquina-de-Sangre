#ifndef STORAGE_H
#define STORAGE_H

#include <sys/mman.h>
#include <sys/stat.h>
#include <dirent.h>
#include <commons/bitarray.h>
#include <fcntl.h>
#include <errno.h>

#include "../../utils/src/utils/utils.h"

typedef enum {
    WORK_IN_PROGRESS,
    COMMITTED
} t_estado_file;

typedef struct {
    int conexion;
    t_log* logger;
    t_list* lista_clientes;
    int block_size;
} t_conexion;

void atender_worker(void* arg);
void inicializar_fs(int, char*, int, int, t_bitarray**, void**, t_log*);
int limpiar_directorio(char*);
void liberar_bitmap(t_bitarray*, void*, size_t);

#endif // STORAGE_H
