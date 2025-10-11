#ifndef MASTER_H_
#define MASTER_H_

#include "../../utils/src/utils/utils.h"

extern pthread_mutex_t mutex_workers;
extern pthread_mutex_t mutex_queries;
extern pthread_mutex_t mutex_ready_queue;
extern pthread_mutex_t mutex_clientes;
extern sem_t sem_ready_queries;

typedef struct {
    int conexion;
    t_log* logger;
    t_list* lista_workers;
    t_queue* cola_ready_queries;
    t_list* lista_queries;
    t_list* lista_clientes;
    char* algoritmo_planificacion;
} t_conexion;

void atender_cliente(void*);
void atender_query_control(int, t_list*, t_log*, t_queue*, t_list*, t_list*, t_list*, char*);
bool prioridad_mas_alta(void*, void*);
int asignar_id_query(t_list*);
void atender_worker(int, t_list*, t_log*, t_queue*, t_list*, t_list*, t_list*, char*);
void respuesta_handshake_worker(int, t_query);
t_query query(int, char*, int);
void liberar_listas(t_list*, t_queue*, t_list*);

#endif /* MASTER_H_ */