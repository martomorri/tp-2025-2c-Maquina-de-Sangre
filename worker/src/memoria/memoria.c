#include "worker.h"
#include "../../worker/src/memoria/memoria.h"

t_list* iniciar_memoria(int tamanio_memoria, int tamanio_bloque_storage){
    int cantidad_marcos = tamanio_memoria / tamanio_bloque_storage;
    char* memoria = malloc(tamanio_memoria);
    t_list* marcos = list_create();
    t_marco_pagina* marco;

    for (int i = 0; i < cantidad_marcos; i++) {
        marco->id_marco = i;
        marco->inicio_marco = memoria + i * tamanio_bloque_storage;
        marco->libre = 1;
        list_add(marcos, marco);
    }

    return marcos;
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

t_marco_pagina* obtener_marco_libre(t_list* marcos, int cantidad_marcos) {
    t_marco_pagina* marco;
    for (int i = 0; i < cantidad_marcos; i++) {
        marco = list_get(marcos, i);
        if (marco->libre) return &marco;
    }
    return NULL; // no hay marcos libres
}

t_entrada_pagina* buscar_pagina(t_tabla_paginas* tabla_paginas, int num_pag) {
    t_entrada_pagina* pagina;
    
    for(int i=0, i<list_size(tabla_paginas.paginas), i++){
        pagina = list_get(tabla_paginas->paginas, i);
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
        pagina->ultima_referencia = -1;
        pagina->uso = 0;

        list_add(tabla_paginas->paginas, pagina);
    }

    return pagina;
}

void cambiar_bit_sucio(t_tabla_paginas* tabla_paginas, int num_pag, int nuevo_estado) {
    t_entrada_pagina* pagina;
    
    for(int i=0; i<list_size(tabla_paginas->paginas); i++){
        pagina = list_get(tabla_paginas->paginas, i);
        if(pagina->numero_pagina == num_pag){
            pagina->sucio = nuevo_estado;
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

t_buffer_direc* leer_de_memoria(t_list* marcos, t_tabla_paginas* tabla_paginas, int a_leer, int direccion_base, int tamanio_pagina, int conexion_storage, int retardo_memoria, int tamanio_memoria, char* algoritmo, t_list* tablas_paginas, t_puntero* puntero, t_log* logger, int query_id) {
    int num_pagina = direccion_base / tamanio_pagina;
    int desplazamiento = direccion_base % tamanio_pagina;
    int espacio_disponible = tamanio_pagina - desplazamiento;

    t_entrada_pagina* pagina = buscar_pagina(tabla_paginas, num_pagina);
    t_marco_pagina* marco;
    char* contenido;
    int bytes_a_leer;
    int bytes_restantes = a_leer;

    char* buffer_destino = malloc(a_leer + 1);
    char* puntero_escritura = buffer_destino;

    t_marco_pagina* marco_cargado;

    t_buffer_direc buffer_direc;
    buffer_direc->direccion_fisica = pagina->id_marco * tamanio_pagina + desplazamiento;

    while (bytes_restantes > 0) {
        pagina = buscar_pagina(tabla_paginas, num_pagina);
    
        if (pagina == NULL || !pagina->presencia) {
            log_debug(logger, "Query %d: - Memoria Miss - File: %s - Tag: %s - Pagina: %d", query_id, tabla_paginas->nombre_file, tabla_paginas->tag, num_pagina);

            contenido = pedir_pagina(tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina, conexion_storage);
            if (pagina == NULL)
                pagina = nueva_entrada(tabla_paginas, num_pagina);
                
            marco_cargado = obtener_marco_libre(marcos, tamanio_memoria/tamanio_pagina);
            if(marco_cargado == NULL) {
                reemplazar_pagina(marcos, algoritmo, tablas_paginas, conexion_storage, tamanio_pagina, puntero);
            } else {
                strcpy(marco_cargado->inicio_marco, contenido);
            }
            pagina-> presencia = 1;
        }

        marco = list_get(marcos, pagina->id_marco);
        bytes_a_leer = (bytes_restantes < espacio_disponible) ? bytes_restantes : espacio_disponible;

        aplicar_retardo_memoria(retardo_memoria);
        memcpy(puntero_escritura, marco->inicio_marco + desplazamiento, bytes_a_leer);
        puntero_escritura += bytes_a_leer;

        if(string_equals_ignore_case(algoritmo, "lru")){
            actualizar_lru(tablas_paginas, tabla_paginas, pagina);
        } else if(string_equals_ignore_case(algoritmo, "clock-m")){
            actualizar_clock_m(pagina);
        }

        bytes_restantes -= bytes_a_leer;
        num_pagina++;
        desplazamiento = 0;
        espacio_disponible = tamanio_pagina;
    }

    *puntero_escritura = '\0';

    buffer_direc->buffer;

    return buffer_direc;
}

int escribir_en_memoria(t_list* marcos, t_tabla_paginas* tabla_paginas, char* contenido_a_escribir, int direccion_base, int tamanio_pagina, int conexion_storage, int retardo_memoria, int tamanio_memoria, char* algoritmo, t_list* tablas_paginas, t_puntero* puntero, t_log* logger, int query_id) {
    int num_pagina = direccion_base / tamanio_pagina;
    int desplazamiento = direccion_base % tamanio_pagina;
    int espacio_disponible = tamanio_pagina - desplazamiento;

    t_entrada_pagina* pagina = buscar_pagina(tabla_paginas, num_pagina);
    char* buffer = contenido_a_escribir;
    char* contenido = NULL;
    int bytes_restantes = strlen(contenido_a_escribir);

    int direccion_fisica = pagina->id_marco * tamanio_pagina + desplazamiento;
    t_marco_pagina* marco_cargado;

    while (bytes_restantes > 0) {
        pagina = buscar_pagina(tabla_paginas, num_pagina);

        if (pagina == NULL || !pagina->presencia) {

            log_debug(logger, "Query %d: - Memoria Miss - File: %s - Tag: %s - Pagina: %d", query_id, tabla_paginas->nombre_file, tabla_paginas->tag, num_pagina);

            contenido = pedir_pagina(tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina, conexion_storage);
            if (pagina == NULL) pagina = nueva_entrada(tabla_paginas);
                
            marco_cargado = obtener_marco_libre(marcos, tamanio_memoria/tamanio_pagina);

            if(marco_cargado == NULL) {
                reemplazar_pagina(marcos, algoritmo, tablas_paginas, conexion_storage, tamanio_pagina, puntero);
            } else {
                strcpy(marco_cargado->inicio_marco, contenido);
            }
            pagina-> presencia = 1;
        }

        t_marco_pagina* marco = list_get(marcos, pagina->id_marco);

        int bytes_a_escribir = (bytes_restantes < espacio_disponible)? bytes_restantes : espacio_disponible;
        aplicar_retardo_memoria(retardo_memoria);

        memcpy(marco->inicio_marco + desplazamiento, buffer, bytes_a_escribir);

        cambiar_bit_sucio(tabla_paginas, num_pagina, 1);

        if(string_equals_ignore_case(algoritmo, "lru")){
            actualizar_lru(tablas_paginas, tabla_paginas, pagina);
        } else if(string_equals_ignore_case(algoritmo, "clock-m")){
            actualizar_clock_m(pagina);
        }

        buffer += bytes_a_escribir;
        bytes_restantes -= bytes_a_escribir;

        num_pagina++;
        desplazamiento = 0;
        espacio_disponible = tamanio_pagina;
    }

    return direccion_fisica;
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

void flushear_filetag(t_list* marcos, t_tabla_paginas* tabla_paginas, int conexion_storage, int tamanio_pagina) {
    t_entrada_pagina* pagina;
    t_marco_pagina* marco;
    t_paquete paquete;

    for(int i=0; i<tabla_paginas->paginas; i++){
        pagina = list_get(tabla_paginas->paginas, i);
        marco = list_get(marcos, pagina->id_marco);
        if(pagina->sucio){
            paquete = crear_paquete();
            agregar_a_paquete(paquete, &ESCRIBIR_BLOQUE, sizeof(t_operacion));
            agregar_a_paquete(paquete, tabla_paginas->nombre_file, strlen(tabla_paginas->nombre_file)+1);
            agregar_a_paquete(paquete, tabla_paginas->nombre_tag, strlen(tabla_paginas->nombre_tag)+1);
            agregar_a_paquete(paquete, &pagina->numero_pagina, sizeof(int));
            agregar_a_paquete(paquete, marco->inicio_marco, tamanio_pagina);
            enviar_paquete(paquete, conexion_storage);
            eliminar_paquete(paquete);
            cambiar_bit_sucio(tabla_paginas, i, 0);
        }
    }

}

void aplicar_retardo_memoria(int retardo_memoria_ms) {
    usleep(retardo_memoria_ms * 1000); // para pasarlo a microsegundos
}

void reemplazar_pagina(t_list* marcos, char* algoritmo, t_list* tablas_paginas, int conexion_storage, int tamanio_pagina, t_puntero* puntero) { 
    if (string_equals_ignore_case(algoritmo, "lru")){
        aplicar_lru(marcos, tablas_paginas, conexion_storage, tamanio_pagina);
    } else if (string_equals_ignore_case(algoritmo, "clock-m")){
        aplicar_clock_m(marcos, tablas_paginas, conexion_storage, puntero, tamanio_pagina);
    } else {
        // algoritmo de reemplazo invalido
    }
}

t_marco_pagina* aplicar_lru(t_list* marcos, t_list* tablas_paginas, int conexion_storage, int tamanio_pagina) {
    t_entrada_pagina* pagina_a_reemplazar;
    t_tabla_paginas* tabla_a_reemplazar;
    int id_marco_a_reemplazar = -1;

    t_marco_pagina* marco;
    t_entrada_pagina* pagina;
    t_tabla_paginas* tabla_paginas;
    t_paquete paquete;

    for(int i = 0; i < list_size(tablas_paginas); i++) {
        tabla_paginas = list_get(tablas_paginas, i);

        for(int j=0; j< list_size(tabla_paginas->paginas); j++) {
            pagina = list_get(tabla_paginas->paginas, j);

            if(pagina->presencia && pagina->ultima_referencia > pagina_a_reemplazar->ultima_referencia){
                pagina_a_reemplazar = pagina;
                tabla_a_reemplazar = tabla_paginas;
            }
        }
    }

    id_marco_a_reemplazar = pagina_a_reemplazar->id_marco;

    pagina_a_reemplazar->presencia = 0;
    pagina_a_reemplazar->id_marco = -1;
    pagina_a_reemplazar-> ultima_referencia = -1;
    pagina_a_reemplazar-> uso = 0;

    marco = list_get(marcos, id_marco_a_reemplazar);
    marco->libre = 1;
    if(pagina_a_reemplazar->sucio) {
        paquete = crear_paquete();
        agregar_a_paquete(paquete, &ESCRIBIR_BLOQUE, sizeof(t_operacion));
        agregar_a_paquete(paquete, tabla_a_reemplazar->nombre_file, strlen(tabla_a_reemplazar->nombre_file)+1);
        agregar_a_paquete(paquete, tabla_a_reemplazar->nombre_tag, strlen(tabla_a_reemplazar->nombre_tag)+1);
        agregar_a_paquete(paquete, &pagina->numero_pagina, sizeof(int));
        agregar_a_paquete(paquete, marco->inicio_marco, tamanio_pagina);
        enviar_paquete(paquete, conexion_storage);
        eliminar_paquete(paquete);
    }

    return marco;
}

t_marco_pagina* aplicar_clock_m(t_list* marcos, t_list* tablas_paginas, int conexion_storage, t_puntero* puntero, int tamanio_pagina) {
    t_marco_pagina* marco;
    t_entrada_pagina* pagina;
    t_tabla_paginas tabla_paginas;
    int pagina_encontrada = 0;
    t_puntero* puntero_aux = puntero;
    t_paquete paquete;
    do {
        tabla_paginas = list_get(tablas_paginas, puntero_aux->indice_tabla);
        pagina = list_get(tabla_paginas->paginas, puntero_aux->numero_pagina);

        if(pagina->presencia && !pagina->sucio && !pagina->uso){
            pagina_encontrada = 1;
        }
        mover_puntero(tablas_paginas, puntero_aux);

    } while(!pagina_encontrada && puntero_aux != puntero);

    if(!pagina_encontrada) {
        do {
            tabla_paginas = list_get(tablas_paginas, puntero_aux->indice_tabla);
            pagina = list_get(tabla_paginas->paginas, puntero_aux->numero_pagina);

            if(pagina->presencia && pagina->sucio && !pagina->uso){
                pagina_encontrada = 1;
            } else {
                pagina->uso = 0;
            }
            mover_puntero(tablas_paginas, puntero_aux);
        } while (!pagina_encontrada && puntero_aux != puntero);

        if(!pagina_encontrada){
            do {
                tabla_paginas = list_get(tablas_paginas, puntero_aux->indice_tabla);
                pagina = list_get(tabla_paginas->paginas, puntero_aux->numero_pagina);

                if(pagina->presencia && !pagina->sucio && !pagina->uso){
                    pagina_encontrada = 1;
                }
                mover_puntero(tablas_paginas, puntero_aux);

            } while(!pagina_encontrada && puntero_aux != puntero);

            if(!pagina_encontrada){
                do {
                    tabla_paginas = list_get(tablas_paginas, puntero_aux->indice_tabla);
                    pagina = list_get(tabla_paginas->paginas, puntero_aux->numero_pagina);

                    if(pagina->presencia && pagina->sucio && !pagina->uso){
                        pagina_encontrada = 1;
                    }
                    mover_puntero(tablas_paginas, puntero_aux);
                } while (!pagina_encontrada && puntero_aux != puntero);
            }
        }
    }
    marco = list_get(marcos, pagina->id_marco);
    if(pagina->sucio){
        paquete = crear_paquete();
        agregar_a_paquete(paquete, &ESCRIBIR_BLOQUE, sizeof(t_operacion));
        agregar_a_paquete(paquete, pagina->nombre_file, strlen(pagina->nombre_file)+1);
        agregar_a_paquete(paquete, pagina->nombre_tag, strlen(pagina->nombre_tag)+1);
        agregar_a_paquete(paquete, marco->inicio_marco, tamanio_pagina);
        enviar_paquete(paquete, conexion_storage);
        eliminar_paquete(paquete);
    }

    
    strcpy(marco->inicio_marco, contenido);
    puntero = puntero_aux;
}

void mover_puntero(t_list* tablas_paginas, t_puntero* puntero_aux){

    if(puntero_aux->numero_pagina == list_size(get_list(tablas_paginas, puntero_aux->indice_tabla)->paginas)-1){
        puntero_aux->numero_pagina = 0;
        if(puntero_aux->indice_tabla == list_size(tablas_paginas)-1){
            puntero_aux->indice_tabla = 0;
        } else {
            puntero_aux->indice_tabla++;
        }
    } else {
        puntero_aux->numero_pagina++;
    }
}

void actualizar_lru (t_list* tablas_paginas, t_entrada_pagina* pagina){
    t_tabla_paginas* tabla_paginas_aux;
    t_entrada_pagina* pagina_aux;
    for(int i=0; i<list_size(tablas_paginas); i++){
        tabla_paginas_aux = list_get(tablas_paginas, i);
        for(int j=0; j<list_size(tabla_paginas->paginas); j++) {
            pagina_aux = list_get(tabla_paginas_aux->paginas, j);

            if(pagina_aux != pagina && pagina_aux->presencia) {
                pagina_aux->ultima_referencia++;
            }
        }
    }
}

void actualizar_clock_m(t_entrada_pagina* pagina) {

    pagina->uso=1;
}











/*
queda: terminar logs
revisar tipos y si pase las variables
revisar que compile
*/