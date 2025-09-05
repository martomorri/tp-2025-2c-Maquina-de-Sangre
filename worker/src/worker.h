#ifndef WORKER_H_
#define WORKER_H_

#include "../../utils/src/utils/utils.h"

int atender_cliente(int, t_log*);
t_log* iniciar_logger(t_log_level);
t_config* iniciar_config(char*);
void paquete(int);
void terminar_programa(int, t_log*, t_config*);

#endif /* WORKER_H_ */