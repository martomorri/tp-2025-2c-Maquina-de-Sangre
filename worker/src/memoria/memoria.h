#ifndef MEMORIA_H_
#define MEMORIA_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id_marco;
    char* inicio_marco;
    int libre;
} t_marco_pagina;

typedef struct {
    int numero_pagina;
    int id_marco;
    int presencia;
    int sucio;
    int ultima_referencia;
    int uso;
} t_entrada_pagina;

typedef struct {
    char* nombre_file;
    char* nombre_tag;
    t_list* paginas;
} t_tabla_paginas;

t_marco_pagina* iniciar_memoria (int, int);
t_tabla_paginas* obtener_tabla_paginas(char*, char*, t_list*);
void liberar_tablas_paginas(t_list*);
t_tabla_paginas* obtener_tabla_paginas(char*, char*, t_list*);
t_entrada_pagina* buscar_pagina(t_tabla_paginas*, int);
char* nueva_entrada(t_tabla_paginas*, int);
t_entrada_pagina* cambiar_bit_sucio(t_tabla_paginas*, int, int);
void cambiar_bit_presencia(t_tabla_paginas*, int, int);
char* leer_de_memoria(t_list*, t_tabla_paginas*, int, int, int, int, int, int, char*, t_list*);
char* pedir_pagina(char*, char*, int, int);
void escribir_en_memoria(t_list*, t_tabla_paginas*, char*, int, int, int, int, int, char*, t_list*);
void flushear_filetag(t_list*, t_tabla_paginas*, int, int);
void aplicar_retardo_memoria(int);
void reemplazar_pagina(t_list*, char*, t_list*, char*, int, int);
void aplicar_lru(t_list*, t_list*, char*, int, int);
void aplicar_clock_m(t_list*, t_list*, char*, int);

#endif /* MEMORIA_H_*/