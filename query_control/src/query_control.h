#ifndef QUERY_CONTROL_H_
#define QUERY_CONTROL_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    char* archivo_query;
    int prioridad;
} t_query;

void handshake_master(int, t_modulo, t_query);
t_query query(char*, int);
void esperar_respuesta_master(int, t_log*);

#endif /* QUERY_CONTROL_H_ */