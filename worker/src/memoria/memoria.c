#include "worker.h"
#include "../../worker/src/memoria/memoria.h"

t_marco_pagina* iniciar_memoria(int tamanio_memoria, int tamanio_bloque_storage){
    int cantidad_marcos = tamanio_memoria / tamanio_bloque_storage;
    t_marco_pagina* memoria = malloc(cantidad_marcos * sizeof(t_marco_pagina));
    for(int i=0; i<cantidad_marcos; i++){
        memoria[i].id = i;
        memoria[i].data = malloc(tamanio_bloque_storage);
        memoria[i].libre = 1;
        memoria[i].sucio = 0;
    }
    return memoria;
}   

t_tabla_paginas* obtener_tabla_paginas(char* file, char* tag, t_list* tablas_paginas){
    t_tabla_paginas* tabla_encontrada = NULL;
    
    for(int i = 0; i < list_size(tablas_paginas); i++){
        t_tabla_paginas* tabla = list_get(tablas_paginas, i);
        if (strcmp(tabla->nombre_file, file) == 0 && strcmp(tabla->nombre_tag, tag) == 0) {
            tabla_encontrada = tabla;
            break;
        }
    }
    
    if (tabla_encontrada != NULL) {
        return tabla_encontrada;
    } else {
        t_tabla_paginas* nueva_tabla = malloc(sizeof(t_tabla_paginas));
        nueva_tabla->nombre_file = strdup(file);
        nueva_tabla->nombre_tag = strdup(tag);
        nueva_tabla->paginas = list_create();
        
        list_add(tablas_paginas, nueva_tabla);
        return nueva_tabla;
    }
}