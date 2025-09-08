#ifndef QUERY_CONTROL_H_
#define QUERY_CONTROL_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    char* archivo_query;
    int prioridad;
} t_query;

void handshake_master(int, t_query);
t_query query(char*, int);

#endif /* QUERY_CONTROL_H_ */