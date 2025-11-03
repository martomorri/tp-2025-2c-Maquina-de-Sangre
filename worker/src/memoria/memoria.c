#include "worker.h"
#include "../../worker/src/memoria/memoria.h"

t_marco_pagina* iniciar_memoria(int tamanio_memoria, int tamanio_bloque_storage){
    int cantidad_marcos = tamanio_memoria / tamanio_bloque_storage;
    t_marco_pagina* memoria = malloc(cantidad_marcos * sizeof(t_marco_pagina));
    t_marco_pagina* marco;
    for(int i=0; i<cantidad_marcos; i++){
        marco = list_get(memoria, i);
        marco->id_marco = i;
        marco->data = calloc(tamanio_bloque_storage, 1);
        marco->libre = 1;
        marco->sucio = 0;
    }
    return memoria;
}

void liberar_memoria(t_marco_pagina* memoria, int cantidad_marcos) {
    for (int i = 0; i < cantidad_marcos; i++) {
        free(memoria[i].data);
    }
    free(memoria);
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

void liberar_tablas_paginas(t_list* tablas_paginas_global) {
    for (int i = 0; i < list_size(tablas_paginas_global); i++) {
        t_tabla_paginas* tabla = list_get(tablas_paginas_global, i);
        free(tabla->nombre_file);
        free(tabla->nombre_tag);
        list_destroy_and_destroy_elements(tabla->paginas, liberar_entrada_pagina);
        free(tabla);
    }
    list_destroy(tablas_paginas_global);
}

void liberar_entrada_pagina(void* entrada) {
    free(entrada);
}

t_marco_pagina* obtener_marco_libre(t_marco_pagina* memoria, int cantidad_marcos) {
    for (int i = 0; i < cantidad_marcos; i++) {
        if (memoria[i].libre) return &memoria[i];
    }
    return NULL; // no hay marcos libres
}

t_entrada_pagina* buscar_pagina(t_tabla_paginas* tabla_paginas, int num_pag) {
    t_entrada_pagina* pagina;
    
    for(int i=0, i<list_size(tabla_paginas.paginas), i++){
        pagina = list_get(tabla_paginas.paginas, i);
        if(pagina->numero_pagina == num_pag){
            return pagina;
        }
    }
    return NULL;
}

void nueva_entrada(t_tabla_paginas* tabla_paginas) {
    t_entrada_pagina* pagina = malloc(sizeof(t_entrada_pagina));
    pagina->numero_pagina= list_size(tabla_paginas);
    pagina->id_marco = -1;
    pagina->presencia = 0;
    pagina->sucio = 0;

    list_add(tabla_paginas.paginas, pagina);

}

void cambiar_bit_sucio(t_tabla_paginas* tabla_paginas, int num_pag) {
    t_entrada_pagina* pagina;
    
    for(int i=0, i<list_size(tabla_paginas.paginas), i++){
        pagina = list_get(tabla_paginas.paginas, i);
        if(pagina->numero_pagina == num_pag){
            pagina->sucio = 1;
        }
    }
}

void cambiar_bit_presencia(t_tabla_paginas* tabla_paginas, int num_pag, int nuevo_estado) {
    t_entrada_pagina* pagina;
    
    for(int i=0, i<list_size(tabla_paginas.paginas), i++){
        pagina = list_get(tabla_paginas.paginas, i);
        if(pagina->numero_pagina == num_pag){
            pagina->presencia = nuevo_estado;
            if(nuevo_estado == 0) {
                pagina->marco = -1;
            }
        }
    }
}

/*void leer_de_memoria(t_marco_pagina* memoria, t_tabla_paginas* tabla_paginas, int num_pagina_base, int desplazamiento) {


}
*/