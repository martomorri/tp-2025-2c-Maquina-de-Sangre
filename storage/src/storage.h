#ifndef STORAGE_H
#define STORAGE_H

#include "../../utils/src/utils/utils.h"

t_log* iniciar_logger(t_log_level log_level);
t_config* iniciar_config(char* archivo_config);
void inicializar_fs(int, char*, t_log*);
void terminar_programa(int, t_log*, t_config*);

#endif // STORAGE_H
