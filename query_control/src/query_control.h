#ifndef QUERY_CONTROL_H_
#define QUERY_CONTROL_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    char* archivo_query;
    int prioridad;
} t_query_procesar;

void handshake_master(int, t_modulo, t_query_procesar);
t_query_procesar query(char*, int);
void esperar_respuesta_master(int, t_log*);

#endif /* QUERY_CONTROL_H_ */