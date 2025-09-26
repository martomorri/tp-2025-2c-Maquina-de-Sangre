#ifndef STORAGE_H
#define STORAGE_H

#include <sys/mman.h>
#include <sys/stat.h>
#include <dirent.h>
#include <commons/bitarray.h>
#include <fcntl.h>
#include <errno.h>

#include "../../utils/src/utils/utils.h"

typedef struct {
    int conexion;
    t_log* logger;
    t_list* lista_clientes;
    int block_size;
} t_conexion;

void atender_workers(int, int, t_log*, t_list*);
void inicializar_fs(int, char*, int, int, t_bitarray*, void*, t_log*);
int limpiar_directorio(char*);
void liberar_bitmap(t_bitarray* bitmap, void* bitmap_ptr);

#endif // STORAGE_H
