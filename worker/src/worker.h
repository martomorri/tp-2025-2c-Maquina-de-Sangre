#ifndef WORKER_H_
#define WORKER_H_

#include "../../utils/src/utils/utils.h"

char* handshake_master(int, t_modulo, int, t_log*);
int handshake_storage(int, int, t_log*);
//void esperar_respuesta_master(int, t_log*);
char* combinar_path_query (char*, char*);
t_list* parsear_query(char* full_path_query);
void ejecutar_query(t_list, int, int, int);
void ejecutar_instruccion(char*, int);
void instruccion_create(char*, int);
void instruccion_truncate(char*, int, int);
void instruccion_delete(char*, int);
void instruccion_commit(char*, int);
void instruccion_tag(char*, int);



#endif /* WORKER_H_ */