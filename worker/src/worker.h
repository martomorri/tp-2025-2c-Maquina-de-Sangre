#ifndef WORKER_H_
#define WORKER_H_

#include "../../utils/src/utils/utils.h"

void handshake_master(int, t_modulo, int, t_log*);
void handshake_storage(int, int, t_log*);
//void esperar_respuesta_master(int, t_log*);

#endif /* WORKER_H_ */