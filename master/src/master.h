#ifndef MASTER_H_
#define MASTER_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id;
    char* archivo_query;
    int prioridad;
} t_query;

typedef struct {
    int conexion;
    int modulo;
    void* info;
} t_cliente;

typedef struct {
    int id_worker;
    int id_query;
} t_worker;

void atender_cliente(int, t_log*, t_list*, t_queue*);
void atender_query_control(t_list*, t_log*, t_queue*, t_list*);
int asignar_id_query(t_queue*, t_query);
void atender_worker(int, t_list*, t_log*, t_queue*, t_list*);
t_log* iniciar_logger(t_log_level);
t_config* iniciar_config(char*);
void respuesta_handshake_worker(int, t_query);
void terminar_programa(int, t_log*, t_config*);
t_query query(int, char*, int);
void liberar_query(t_query*);

#endif /* MASTER_H_ */