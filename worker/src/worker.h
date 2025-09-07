#ifndef WORKER_H_
#define WORKER_H_

#include "../../utils/src/utils/utils.h"

t_log* iniciar_logger(t_log_level);
t_config* iniciar_config(char*);
void handshake_master(int, int, int);
void esperar_respuesta_master(int, t_log*);
void terminar_programa(int, t_log*, t_config*);

#endif /* WORKER_H_ */