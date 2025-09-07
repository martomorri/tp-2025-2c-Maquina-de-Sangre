#ifndef QUERY_CONTROL_H_
#define QUERY_CONTROL_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    char* archivo_query;
    int prioridad;
} t_query;

t_log* iniciar_logger(t_log_level);
t_config* iniciar_config(char*);
void handshake_master(int, t_query);
void terminar_programa(int, t_log*, t_config*);
t_query query(char*, int);

#endif /* QUERY_CONTROL_H_ */