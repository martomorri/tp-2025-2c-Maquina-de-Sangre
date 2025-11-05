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
    t_marco_pagina* marco;
    for (int i = 0; i < cantidad_marcos; i++) {
        marco = list_get(memoria, i);
        free(marco->data);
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
    t_marco_pagina* marco;
    for (int i = 0; i < cantidad_marcos; i++) {
        marco = list_get(memoria, i);
        if (marco->libre) return &marco;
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

t_entrada_pagina* nueva_entrada(t_tabla_paginas* tabla_paginas, int indice_nueva_pagina) {
    t_entrada_pagina* pagina;
    for(int i=list_size(tabla_paginas); i<indice_nueva_pagina; i++){
        pagina = malloc(sizeof(t_entrada_pagina));
        pagina->numero_pagina= i;
        pagina->id_marco = -1;
        pagina->presencia = 0;
        pagina->sucio = 0;

        list_add(tabla_paginas.paginas, pagina);
    }

    return pagina;
}

void cambiar_bit_sucio(t_tabla_paginas* tabla_paginas, int num_pag) {
    t_entrada_pagina* pagina;
    
    for(int i=0; i<list_size(tabla_paginas.paginas); i++){
        pagina = list_get(tabla_paginas.paginas, i);
        if(pagina->numero_pagina == num_pag){
            pagina->sucio = 1;
        }
    }
}

void cambiar_bit_presencia(t_tabla_paginas* tabla_paginas, int num_pag, int nuevo_estado) {
    t_entrada_pagina* pagina;
    
    for(int i=0; i<list_size(tabla_paginas.paginas), i++){
        pagina = list_get(tabla_paginas.paginas, i);
        if(pagina->numero_pagina == num_pag){
            pagina->presencia = nuevo_estado;
            if(nuevo_estado == 0) {
                pagina->marco = -1;
            }
        }
    }
}

char* leer_de_memoria(t_marco_pagina* memoria, t_tabla_paginas* tabla_paginas, int a_leer, int direccion_base, int tamanio_pagina, int conexion_storage, char* file, char* tag) {
    int num_pagina = direccion_base / tamanio_pagina;
    int desplazamiento = direccion_base % tamanio_pagina;
    int espacio_disponible = tamanio_pagina - desplazamiento;

    t_entrada_pagina* pagina;
    t_marco_pagina* marco;
    char* contenido;
    int bytes_a_leer;
    int bytes_restantes = a_leer;

    char* buffer_destino = malloc(a_leer + 1);
    char* puntero_escritura = buffer_destino;

    while (bytes_restantes > 0) {
        pagina = buscar_pagina(tabla_paginas, num_pagina);
    
        if (pagina == NULL || !pagina->presencia) {
            contenido = pedir_pagina(file, tag, num_pagina, conexion_storage);
            if (pagina == NULL)
                pagina = nueva_entrada(tabla_paginas);
            // aplicar algoritmo de reemplazo
        }

        marco = list_get(memoria, pagina->id_marco);
        bytes_a_leer = (bytes_restantes < espacio_disponible) ? bytes_restantes : espacio_disponible;

        memcpy(puntero_escritura, marco->data + desplazamiento, bytes_a_leer);
        puntero_escritura += bytes_a_leer;

        bytes_restantes -= bytes_a_leer;
        num_pagina++;
        desplazamiento = 0;
        espacio_disponible = tamanio_pagina;
    }

    *puntero_escritura = '\0';

    return buffer_destino;
}



void escribir_en_memoria(t_marco_pagina* memoria, t_tabla_paginas* tabla_paginas, char* contenido_a_escribir, int direccion_base, int tamanio_pagina, int conexion_storage, char* file, char* tag) {
    int num_pagina = direccion_base / tamanio_pagina;
    int desplazamiento = direccion_base % tamanio_pagina;
    int espacio_disponible = tamanio_pagina - desplazamiento;

    char* buffer = contenido_a_escribir;
    char* contenido = NULL;
    int bytes_restantes = strlen(contenido_a_escribir);

    while (bytes_restantes > 0) {
        t_entrada_pagina* pagina = buscar_pagina(tabla_paginas, num_pagina);

        if (pagina == NULL || !pagina->presencia) {
            contenido = pedir_pagina(file, tag, num_pagina, conexion_storage);

            if (pagina == NULL) {
                pagina = nueva_entrada(tabla_paginas, num_pagina);
            }

            // aplicar_algoritmo_reemplazo(...);

            pagina->presencia = 1;
        }

        t_marco_pagina* marco = list_get(memoria, pagina->id_marco);

        int bytes_a_escribir = (bytes_restantes < espacio_disponible)? bytes_restantes : espacio_disponible;

        memcpy(marco->data + desplazamiento, buffer, bytes_a_escribir);

        if(bytes_restantes < espacio_disponible){
            memcpy(marco->data + desplazamiento + bytes_a_escribir, '\0', 1);
        }

        cambiar_bit_sucio(tabla_paginas, num_pagina, 1);

        buffer += bytes_a_escribir;
        bytes_restantes -= bytes_a_escribir;

        num_pagina++;
        desplazamiento = 0;
        espacio_disponible = tamanio_pagina;
    }

}



char* pedir_pagina(char* file, char* tag, int num_pagina_solicitada, int conexion_storage) {
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &LEER_BLOQUE, sizeof(t_operacion));
    agregar_a_paquete(paquete, file, strlen(file)+1);
    agregar_a_paquete(paquete, tag, strlen(tag)+1);
    agregar_a_paquete(paquete, num_pagina_solicitada, sizeof(int));
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);

    int cod_op = recibir_operacion(conexion_storage);

    char* contenido = recibir_paquete(conexion_storage);

    return contenido;
}

