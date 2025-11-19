#ifndef STORAGE_H
#define STORAGE_H

#include <sys/mman.h>
#include <sys/stat.h>
#include <dirent.h>
#include <commons/bitarray.h>
#include <commons/crypto.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>

#include "../../utils/src/utils/utils.h"

typedef struct {
    int conexion;
    t_log* logger;
    t_list* lista_clientes;
    int fs_size;
    int block_size;
    int retardo_operacion;
    int retardo_acceso_bloque;
    char* punto_montaje;
    t_bitarray* bitmap;
} t_conexion;

void* atender_worker(void* arg);
int crear_file(int, int, t_log*, char*, char*, char*);
int truncar_file_tag(int, int, t_log*, char*, int, t_bitarray*, char*, char*, int);
int crear_tag(int, int, t_log*, char*, char*, char*, char*, char*);
int commit_tag(int, int, t_log*, char*, int, int, t_bitarray*, int, char*, char*);
int escribir_bloque(int, int, t_log*, char*, int, int, t_bitarray*, char*, char*, int, char*);
int leer_bloque(int, int, t_log*, char*, char*, char*, int, int, char*);
int eliminar_tag(int, int, t_log*, char*, t_bitarray*, char*, char*);
char* string_array_join_with(char**, char*);
int clonar_tag_con_hardlinks(const char*, const char*);
int copiar_archivo(const char*, const char*);
void inicializar_fs(int, char*, int, int, t_bitarray**, void**, t_log*);
void limpiar_fs(char*, t_log*);
int limpiar_directorio(char*);
void liberar_bitmap(t_bitarray*, void*, size_t);

#endif // STORAGE_H
