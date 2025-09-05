#ifndef MASTER_H_
#define MASTER_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id;
    char* archivo_query;
    int prioridad;
} t_query;

typedef enum {
    QUERY_CONTROL,
    WORKER
} modulo;

int atender_cliente(int, t_log*);
t_log* iniciar_logger(t_log_level);
t_config* iniciar_config(char*);
void paquete(int);
void terminar_programa(int, t_log*, t_config*);
t_query query(char*, int);

#endif /* MASTER_H_ */