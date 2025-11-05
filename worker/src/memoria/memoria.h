#ifndef MEMORIA_H_
#define MEMORIA_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id_marco;
    char* data;
    int libre;
} t_marco_pagina;

typedef struct {
    int numero_pagina;
    int id_marco;
    int presencia;
    int sucio;
} t_entrada_pagina;

typedef struct {
    char* nombre_file;
    char* nombre_tag;
    t_list* paginas;
} t_tabla_paginas;

t_marco_pagina* iniciar_memoria (int, int);
void liberar_memoria(t_marco_pagina*, int);
t_tabla_paginas* obtener_tabla_paginas(char*, char*, t_list*);
void liberar_tablas_paginas(t_list*);
void liberar_entrada_pagina(void*);
t_marco_pagina* obtener_marco_libre(t_marco_pagina*, int);
t_entrada_pagina* buscar_pagina(t_tabla_paginas*, int);
char* nueva_entrada(t_tabla_paginas*, int);
t_entrada_pagina* cambiar_bit_sucio(t_tabla_paginas*, int);
void cambiar_bit_presencia(t_tabla_paginas*, int, int);
char* leer_de_memoria(t_marco_pagina*, t_tabla_paginas*, int, int, int, int, char*, char*);
char* pedir_pagina(char*, char*, int, int);
void escribir_en_memoria(t_marco_pagina*, t_tabla_paginas*, char*, int, int, int, char*, char*);

#endif /* MEMORIA_H_*/