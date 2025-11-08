#ifndef WORKER_H_
#define WORKER_H_

#include <stdbool.h>
#include "../../utils/src/utils/utils.h"
#include "memoria/memoria.h"

extern pthread_mutex_t mutex_flag_desalojo;
extern int* flag_desalojo;
typedef struct {
    int* id;
    int* program_counter;
    char* path;
} t_query_id_path;

typedef struct {
    int* flag_desalojo;
    int conexion_master;
    t_log* logger;
    t_list* marcos;
    t_list* tablas_paginas;
    int conexion_storage;
    int tamanio_pagina;
    int query_id;
} t_args_desalojo;

t_query_id_path handshake_master(int, t_modulo, int, t_log*);
int handshake_storage(int, int, t_log*);
char* combinar_path_query (char*, char*);
t_list* parsear_query(char* full_path_query);
void ejecutar_query(t_list*, int, int, int, t_log*, int*, int, t_list*, t_list*, int, char*, t_puntero*);
int ejecutar_instruccion(t_operacion, char*, int, int, int, t_list*, t_list*, int, char*, t_puntero*, t_log*, int);
void instruccion_create(char*, int);
void instruccion_truncate(char*, int, int);
void instruccion_delete(char*, int);
void instruccion_commit(char*, int, t_list*, t_list*, int);
void instruccion_tag(char*, int);
t_respuesta_operacion esperar_respuesta_storage(int);
t_operacion obtener_operacion_enum(char*);
void* esperar_mensaje_desalojo(void*);
void recibir_queries(int, char*, int, int, t_log*, t_list*, t_list*, int, char*, t_puntero*);
void instruccion_read(char*, int, int, t_list*, t_list*, int, int, char*, int, t_puntero*, t_log*, int);
void instruccion_write(char*, int, t_list*, t_list*, int, int, char*, int, t_puntero*, t_log*, int);
void instruccion_flush(char*, int, t_list*, t_list*);



#endif /* WORKER_H_ */