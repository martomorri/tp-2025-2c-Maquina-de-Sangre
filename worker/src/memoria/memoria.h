#ifndef MEMORIA_H_
#define MEMORIA_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id_marco;
    char* data;          // Contenido del bloque (tamaño = BLOCK_SIZE)
    int libre;
} t_marco_pagina;

typedef struct {
    int numero_pagina;     // Número de página lógica en el File
    int id_marco;        // Marco asignado (-1 si no está presente)
    int presencia;
    int sucio;
} t_entrada_pagina;

typedef struct {
    char* nombre_file;
    char* nombre_tag;
    t_list* paginas;       // Lista de page_table_entry_t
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


#endif /* MEMORIA_H_*/