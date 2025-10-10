#ifndef MEMORIA_H_
#define MEMORIA_H_

#include "../../utils/src/utils/utils.h"

typedef struct {
    int id_marco;
    char* data;          // Contenido del bloque (tamaño = BLOCK_SIZE)
    int libre;
    int sucio;
} t_marco_pagina;

typedef struct {
    int numero_pagina;     // Número de página lógica en el File
    int id_marco;        // Marco asignado (-1 si no está presente)
    bool presencia;
    bool sucio;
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

#endif /* MEMORIA_H_*/