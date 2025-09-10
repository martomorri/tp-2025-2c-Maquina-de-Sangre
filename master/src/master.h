#ifndef MASTER_H_
#define MASTER_H_

#include "../../utils/src/utils/utils.h"

void atender_cliente(int, t_log*, t_list*, t_queue*, t_list*);
void atender_query_control(int, t_list*, t_log*, t_queue*, t_list*, t_list*, t_list*);
int asignar_id_query(t_list*);
void atender_worker(int, t_list*, t_log*, t_queue*, t_list*, t_list*, t_list*);
void respuesta_handshake_worker(int, t_query);
t_query query(int, char*, int);
void liberar_listas(t_list*, t_queue*, t_list*);

#endif /* MASTER_H_ */