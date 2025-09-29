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

void tabla_paginas(char* file, char* tag, t_list* tablas_paginas){ // revisar, está raro. tal vez no se ponga lista[indice]
    t_tabla_paginas tabla = NULL;
    t_entrada_pagina pagina;
    for(int i=0, i< list_size(tablas_paginas), i++){
        if (strcmp(tablas_paginas[i].nombre_file, file) == 0 && strcmp(tablas_paginas[i].nombre_tag, tabla_pagina == 0 && list_size(tabla_paginas[i].paginas)>=1) {
            tabla = tablas_paginas[i];
        }
    }

    if(tabla = NULL){
        tabla.nombre_file = file;
        tabla.nombre_tag = tag;
        tabla.paginas = [];
        list_add(tabla.paginas, pagina);
    }


}