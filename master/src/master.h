#ifndef MASTER_H_
#define MASTER_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id;
    char* archivo_query;
    int prioridad;
    int estado;
} t_query;

typedef enum {
    READY,
    EXEC,
    EXIT
} estado_query;

void atender_cliente(int, t_log*, t_list*, t_queue*);
void atender_query_control(int, t_list*, t_log*, t_queue*, t_list*, t_list*);
int asignar_id_query(t_list*);
void atender_worker(int, t_list*, t_log*, t_queue*, t_list*, t_list*);
void respuesta_handshake_worker(int, t_query);
t_query query(int, char*, int);
void liberar_worker(t_worker*);
void liberar_cliente(t_cliente*);
void liberar_listas(t_list*, t_queue*, t_list*);
void liberar_query(t_query*);

#endif /* MASTER_H_ */