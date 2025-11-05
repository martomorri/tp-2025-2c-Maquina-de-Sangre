#ifndef MASTER_H_
#define MASTER_H_

#include "../../utils/src/utils/utils.h"

extern pthread_mutex_t mutex_workers;
extern pthread_mutex_t mutex_queries;
extern pthread_mutex_t mutex_ready_queue;
extern pthread_mutex_t mutex_clientes;
extern sem_t sem_ready_queries;
extern sem_t sem_workers_libres;

typedef struct {
    int conexion;
    t_log* logger;
    t_list* lista_workers;
    t_queue* cola_ready_queries;
    t_list* lista_queries;
    t_list* lista_clientes;
    char* algoritmo_planificacion;
    int tiempo_aging;
} t_conexion;

typedef struct {
    t_query* query;
    int tiempo_aging;
    t_list* lista_queries;
    t_log* logger;
} t_argumentos_aging;

typedef struct {
    char* algoritmo_planificacion;
    t_queue* cola_ready_queries;
    t_list* lista_queries;
    t_list* lista_workers;
    t_list* lista_clientes;
    t_log* logger;
} t_argumentos_planificador;

void* planificador(void*);
t_worker* obtener_worker_libre(t_list*);
t_query* chequear_victima_prioridad(t_list*, t_log*);
void atender_cliente(void*);
void atender_query_control(int, t_list*, t_log*, t_queue*, t_list*, t_list*, t_list*, char*, int);
void* aging_query(void*);
t_cliente* buscar_worker_por_id_query(t_list*, int);
bool prioridad_mas_alta(void*, void*);
int asignar_id_query(t_list*);
void desalojar_query(t_cliente*, t_query*, t_log*, char*);
void atender_worker(int, t_list*, t_log*, t_queue*, t_list*, t_list*, t_list*, char*);
void finalizar_query(t_list*, t_query*, int, int, char*, t_log*);
t_cliente* buscar_cliente_query(t_list*, int);
void enviar_mensaje_lectura_qc(char*, char*, int, t_log*);
t_cliente* buscar_cliente_por_worker(t_list*, int);
bool esta_ready(void*);
t_query* buscar_query_en_worker(t_list*, t_worker*);
t_query* buscar_query_id(t_list*, int);
void avisar_finalizacion_query(t_list*, t_query*, t_log*);
void enviar_query(int, t_query);
t_query query(int, char*, int);
void liberar_listas(t_list*, t_queue*, t_list*);

#endif /* MASTER_H_ */