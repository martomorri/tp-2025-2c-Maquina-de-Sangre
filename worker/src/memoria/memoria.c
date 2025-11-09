#include "worker.h"
#include "../../worker/src/memoria/memoria.h"

t_list *iniciar_memoria(int tamanio_memoria, int tamanio_bloque_storage)
{
    int cantidad_marcos = tamanio_memoria / tamanio_bloque_storage;
    char *memoria = malloc(tamanio_memoria);
    t_list *marcos = list_create();
    t_marco_pagina *marco;

    for (int i = 0; i < cantidad_marcos; i++)
    {
        marco = malloc(sizeof(t_marco_pagina));
        marco->id_marco = i;
        marco->inicio_marco = memoria + i * tamanio_bloque_storage;
        marco->libre = 1;
        list_add(marcos, marco);
    }

    return marcos;
}

t_tabla_paginas *obtener_tabla_paginas(char *file, char *tag, t_list *tablas_paginas)
{
    t_tabla_paginas *tabla_encontrada = NULL;

    for (int i = 0; i < list_size(tablas_paginas); i++)
    {
        t_tabla_paginas *tabla = list_get(tablas_paginas, i);
        if (strcmp(tabla->nombre_file, file) == 0 && strcmp(tabla->nombre_tag, tag) == 0)
        {
            tabla_encontrada = tabla;
            break;
        }
    }

    if (tabla_encontrada != NULL)
    {
        return tabla_encontrada;
    }
    else
    {
        t_tabla_paginas *nueva_tabla = malloc(sizeof(t_tabla_paginas));
        nueva_tabla->nombre_file = strdup(file);
        nueva_tabla->nombre_tag = strdup(tag);
        nueva_tabla->paginas = list_create();

        list_add(tablas_paginas, nueva_tabla);
        return nueva_tabla;
    }
}

t_marco_pagina *obtener_marco_libre(t_list *marcos, int cantidad_marcos)
{
    t_marco_pagina *marco;
    for (int i = 0; i < cantidad_marcos; i++)
    {
        marco = list_get(marcos, i);
        if (marco->libre)
            return marco;
    }
    return NULL; // no hay marcos libres
}

t_entrada_pagina *buscar_pagina(t_tabla_paginas *tabla_paginas, int num_pag)
{
    t_entrada_pagina *pagina;
    for (int i = 0; i < list_size(tabla_paginas->paginas); i++)
    {
        pagina = list_get(tabla_paginas->paginas, i);
        if (pagina->numero_pagina == num_pag)
            return pagina;
    }
    return NULL;
}

t_entrada_pagina *nueva_entrada(t_tabla_paginas *tabla_paginas, int indice_nueva_pagina)
{
    t_entrada_pagina *pagina = NULL;

    for (int i = list_size(tabla_paginas->paginas); i <= indice_nueva_pagina; i++)
    {
        pagina = malloc(sizeof(t_entrada_pagina));
        pagina->numero_pagina = i;
        pagina->id_marco = -1;
        pagina->presencia = 0;
        pagina->sucio = 0;
        pagina->ultima_referencia = -1;
        pagina->uso = 0;

        list_add(tabla_paginas->paginas, pagina);
    }

    return pagina;
}

void cambiar_bit_sucio(t_tabla_paginas *tabla_paginas, int num_pag, int nuevo_estado)
{
    t_entrada_pagina *pagina;

    for (int i = 0; i < list_size(tabla_paginas->paginas); i++)
    {
        pagina = list_get(tabla_paginas->paginas, i);
        if (pagina->numero_pagina == num_pag)
        {
            pagina->sucio = nuevo_estado;
        }
    }
}

void cambiar_bit_presencia(t_tabla_paginas *tabla_paginas, int num_pag, int nuevo_estado)
{
    t_entrada_pagina *pagina;

    for (int i = 0; i < list_size(tabla_paginas->paginas); i++)
    {
        pagina = list_get(tabla_paginas->paginas, i);
        if (pagina->numero_pagina == num_pag)
        {
            pagina->presencia = nuevo_estado;
            if (nuevo_estado == 0)
            {
                pagina->id_marco = -1;
            }
        }
    }
}

char *leer_de_memoria(t_list *marcos, t_tabla_paginas *tabla_paginas, int a_leer, int direccion_base,
                      int tamanio_pagina, int conexion_storage, int retardo_memoria, int tamanio_memoria,
                      char *algoritmo, t_list *tablas_paginas, t_puntero *puntero, t_log *logger, int query_id)
{
    int num_pagina = direccion_base / tamanio_pagina;
    int desplazamiento = direccion_base % tamanio_pagina;
    int espacio_disponible = tamanio_pagina - desplazamiento;

    int bytes_restantes = a_leer;
    int bytes_a_leer;

    char *buffer_destino = malloc(a_leer + 1);
    char *puntero_escritura = buffer_destino;

    t_entrada_pagina *pagina;
    t_marco_pagina *marco;
    char *contenido;

    while (bytes_restantes > 0)
    {
        pagina = buscar_pagina(tabla_paginas, num_pagina);

        if (pagina == NULL || !pagina->presencia)
        {
            log_debug(logger,
                      "Query %d: - Memoria Miss - File: %s - Tag: %s - Pagina: %d",
                      query_id, tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina);

            contenido = pedir_pagina(tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina, conexion_storage);

            if (pagina == NULL)
                pagina = nueva_entrada(tabla_paginas, num_pagina);

            asignar_marco(marcos, tablas_paginas, tabla_paginas, pagina, contenido, logger,
                          tamanio_pagina, conexion_storage, tamanio_memoria, algoritmo, puntero, query_id);
        }
        else
        {
            log_debug(logger,
                      "Query %d: - Memoria Hit - File: %s - Tag: %s - Pagina: %d",
                      query_id, tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina);
        }

        marco = list_get(marcos, pagina->id_marco);
        int direccion_fisica = pagina->id_marco * tamanio_pagina + desplazamiento;
        bytes_a_leer = (bytes_restantes < espacio_disponible) ? bytes_restantes : espacio_disponible;

        aplicar_retardo_memoria(retardo_memoria);
        memcpy(puntero_escritura, marco->inicio_marco + desplazamiento, bytes_a_leer);
        puntero_escritura += bytes_a_leer;

        log_info(logger,
                 "Query %d: Acción: LEER - Dirección Física: %d - Valor: %.*s",
                 query_id, direccion_fisica, bytes_a_leer, marco->inicio_marco + desplazamiento);

        if (string_equals_ignore_case(algoritmo, "lru"))
            actualizar_lru(tablas_paginas, pagina);
        else if (string_equals_ignore_case(algoritmo, "clock-m"))
            actualizar_clock_m(pagina);

        bytes_restantes -= bytes_a_leer;
        num_pagina++;
        desplazamiento = 0;
        espacio_disponible = tamanio_pagina;
    }

    *puntero_escritura = '\0';
    return buffer_destino;
}

void escribir_en_memoria(t_list *marcos, t_tabla_paginas *tabla_paginas, char *contenido_a_escribir, int direccion_base, int tamanio_pagina, int conexion_storage,
                        int retardo_memoria, int tamanio_memoria, char *algoritmo, t_list *tablas_paginas, t_puntero *puntero, t_log *logger, int query_id)
{
    int num_pagina = direccion_base / tamanio_pagina;
    int desplazamiento = direccion_base % tamanio_pagina;
    int espacio_disponible = tamanio_pagina - desplazamiento;

    int bytes_restantes = strlen(contenido_a_escribir);
    int bytes_a_escribir;

    char *buffer = contenido_a_escribir;
    char *contenido;

    t_entrada_pagina *pagina;
    t_marco_pagina *marco;


    while (bytes_restantes > 0)
    {

        pagina = buscar_pagina(tabla_paginas, num_pagina);

        if (pagina == NULL || !pagina->presencia)
        {
            log_debug(logger, "Query %d: - Memoria Miss - File: %s - Tag: %s - Pagina: %d", query_id, tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina);

            contenido = pedir_pagina(tabla_paginas->nombre_file, tabla_paginas->nombre_tag, num_pagina, conexion_storage);

            if (pagina == NULL)
                pagina = nueva_entrada(tabla_paginas, num_pagina);

            asignar_marco(marcos, tablas_paginas, tabla_paginas, pagina, contenido, logger, tamanio_pagina, conexion_storage, tamanio_memoria, algoritmo, puntero, query_id);
        }

        marco = list_get(marcos, pagina->id_marco);
        bytes_a_escribir = (bytes_restantes < espacio_disponible) ? bytes_restantes : espacio_disponible;

        aplicar_retardo_memoria(retardo_memoria);
        memcpy(marco->inicio_marco + desplazamiento, buffer, bytes_a_escribir);

        int direccion_fisica = pagina->id_marco * tamanio_pagina + desplazamiento;
        log_info(logger,
                 "Query %d: Acción: ESCRIBIR - Dirección Física: %d - Valor: %.*s",
                 query_id, direccion_fisica, bytes_a_escribir, buffer);

        cambiar_bit_sucio(tabla_paginas, num_pagina, 1);

        if (string_equals_ignore_case(algoritmo, "lru"))
        {
            actualizar_lru(tablas_paginas, pagina);
        }
        else if (string_equals_ignore_case(algoritmo, "clock-m"))
        {
            actualizar_clock_m(pagina);
        }

        buffer += bytes_a_escribir;
        bytes_restantes -= bytes_a_escribir;

        num_pagina++;
        desplazamiento = 0;
        espacio_disponible = tamanio_pagina;
    }
}

char *pedir_pagina(char *file, char *tag, int num_pagina_solicitada, int conexion_storage)
{
    t_paquete *paquete = crear_paquete();
    t_operacion operacion = LEER_BLOQUE;
    agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
    agregar_a_paquete(paquete, file, strlen(file) + 1);
    agregar_a_paquete(paquete, tag, strlen(tag) + 1);
    agregar_a_paquete(paquete, &num_pagina_solicitada, sizeof(int));
    enviar_paquete(paquete, conexion_storage);
    eliminar_paquete(paquete);

    int cod_op = recibir_operacion(conexion_storage);
    if (cod_op == -1)
    {
        log_error(NULL, "## Error al recibir la pagina de Storage");
        return NULL;
    }

    t_list *paquete_recibido = recibir_paquete(conexion_storage);
    // FALTA CONTROLAR SI HUBO UN ERROR
    char* contenido = list_get(paquete_recibido, 1);

    list_destroy_and_destroy_elements(paquete_recibido, free);

    return contenido;
}

void flushear_filetag(t_list *marcos, t_tabla_paginas *tabla_paginas, int conexion_storage, int tamanio_pagina, int query_id)
{
    t_entrada_pagina *pagina;
    t_marco_pagina *marco;
    t_paquete* paquete;

    for (int i = 0; i < list_size(tabla_paginas->paginas); i++)
    {
        pagina = list_get(tabla_paginas->paginas, i);
        marco = list_get(marcos, pagina->id_marco);
        if (pagina->sucio && (query_id == -1 || query_id == pagina->query_id))
        {
            paquete = crear_paquete();
            t_operacion operacion = ESCRIBIR_BLOQUE;
            agregar_a_paquete(paquete, &operacion, sizeof(t_operacion));
            agregar_a_paquete(paquete, tabla_paginas->nombre_file, strlen(tabla_paginas->nombre_file) + 1);
            agregar_a_paquete(paquete, tabla_paginas->nombre_tag, strlen(tabla_paginas->nombre_tag) + 1);
            agregar_a_paquete(paquete, &pagina->numero_pagina, sizeof(int));
            agregar_a_paquete(paquete, marco->inicio_marco, tamanio_pagina);
            enviar_paquete(paquete, conexion_storage);
            eliminar_paquete(paquete);
            cambiar_bit_sucio(tabla_paginas, pagina->numero_pagina, 0);
        }
    }
}

void aplicar_retardo_memoria(int retardo_memoria_ms)
{
    usleep(retardo_memoria_ms * 1000); // para pasarlo a microsegundos
}

t_reemplazo *liberar_marco(t_list *marcos, char *algoritmo, t_list *tablas_paginas,
                           int conexion_storage, int tamanio_pagina, t_puntero *puntero)
{
    if (string_equals_ignore_case(algoritmo, "lru"))
    {
        return aplicar_lru(marcos, tablas_paginas, conexion_storage, tamanio_pagina);
    }
    else if (string_equals_ignore_case(algoritmo, "clock-m"))
    {
        return aplicar_clock_m(marcos, tablas_paginas, conexion_storage, puntero, tamanio_pagina);
    }
    return NULL;
}

t_reemplazo *aplicar_lru(t_list *marcos, t_list *tablas_paginas, int conexion_storage, int tamanio_pagina)
{

    t_entrada_pagina *victima = NULL;
    t_tabla_paginas *tabla_victima = NULL;
    int menor_ref = 9999;

    for (int i = 0; i < list_size(tablas_paginas); i++)
    {
        t_tabla_paginas *tabla = list_get(tablas_paginas, i);
        for (int j = 0; j < list_size(tabla->paginas); j++)
        {
            t_entrada_pagina *pag = list_get(tabla->paginas, j);
            if (pag->presencia && pag->ultima_referencia < menor_ref)
            {
                menor_ref = pag->ultima_referencia;
                victima = pag;
                tabla_victima = tabla;
            }
        }
    }

    t_marco_pagina *marco = list_get(marcos, victima->id_marco);

    if (victima->sucio)
    {
        t_paquete *paquete = crear_paquete();
        t_operacion op = ESCRIBIR_BLOQUE;
        agregar_a_paquete(paquete, &op, sizeof(t_operacion));
        agregar_a_paquete(paquete, tabla_victima->nombre_file, strlen(tabla_victima->nombre_file) + 1);
        agregar_a_paquete(paquete, tabla_victima->nombre_tag, strlen(tabla_victima->nombre_tag) + 1);
        agregar_a_paquete(paquete, &victima->numero_pagina, sizeof(int));
        agregar_a_paquete(paquete, marco->inicio_marco, tamanio_pagina);
        enviar_paquete(paquete, conexion_storage);
        eliminar_paquete(paquete);
    }

    victima->presencia = 0;
    victima->sucio = 0;
    victima->id_marco = -1;
    marco->libre = 1;

    t_reemplazo *info = malloc(sizeof(t_reemplazo));
    info->marco_liberado = marco->id_marco;
    info->file_viejo = tabla_victima->nombre_file;
    info->tag_viejo = tabla_victima->nombre_tag;
    info->num_pag_vieja = victima->numero_pagina;

    return info;
}

t_reemplazo* aplicar_clock_m(t_list* marcos, t_list* tablas_paginas, int conexion_storage, t_puntero* puntero, int tamanio_pagina) {
    t_puntero puntero_aux = *puntero;
    t_tabla_paginas* tabla_paginas;
    t_entrada_pagina* pagina = NULL;
    t_marco_pagina* marco = NULL;
    int pagina_encontrada = 0;
    int pasada = 0;

    t_reemplazo* info_reemplazo = malloc(sizeof(t_reemplazo));

    while (!pagina_encontrada && pasada < 4) {
        do {
            tabla_paginas = list_get(tablas_paginas, puntero_aux.indice_tabla);
            pagina = list_get(tabla_paginas->paginas, puntero_aux.numero_pagina);

            switch (pasada) {
                case 0:
                    // Primera pasada: (uso=0, sucio=0)
                    if (pagina->presencia && !pagina->uso && !pagina->sucio)
                        pagina_encontrada = 1;
                    break;

                case 1:
                    // Segunda pasada: (uso=0, sucio=1) → setear uso=0
                    if (pagina->presencia && !pagina->uso && pagina->sucio)
                        pagina_encontrada = 1;
                    else
                        pagina->uso = 0;
                    break;

                case 2:
                    // Tercera pasada: (uso=0, sucio=0) otra vez
                    if (pagina->presencia && !pagina->uso && !pagina->sucio)
                        pagina_encontrada = 1;
                    break;

                case 3:
                    // Cuarta pasada: (uso=0, sucio=1)
                    if (pagina->presencia && !pagina->uso && pagina->sucio)
                        pagina_encontrada = 1;
                    break;
            }

            mover_puntero(tablas_paginas, &puntero_aux);

        } while (!pagina_encontrada && (puntero_aux.indice_tabla != puntero->indice_tabla || puntero_aux.numero_pagina != puntero->numero_pagina));

        pasada++;
    }

    if (pagina_encontrada) {
        marco = list_get(marcos, pagina->id_marco);
        info_reemplazo->num_pag_vieja = pagina->numero_pagina;
        info_reemplazo->marco_liberado = marco->id_marco;
        info_reemplazo->tabla_vieja = tabla_paginas;

        // Si la víctima está sucia, escribir de vuelta a Storage
        if (pagina->sucio) {
            t_paquete* paquete = crear_paquete();
            t_operacion op = ESCRIBIR_BLOQUE;

            agregar_a_paquete(paquete, &op, sizeof(t_operacion));
            agregar_a_paquete(paquete, tabla_paginas->nombre_file, strlen(tabla_paginas->nombre_file) + 1);
            agregar_a_paquete(paquete, tabla_paginas->nombre_tag, strlen(tabla_paginas->nombre_tag) + 1);
            agregar_a_paquete(paquete, marco->inicio_marco, tamanio_pagina);

            enviar_paquete(paquete, conexion_storage);
            eliminar_paquete(paquete);

            pagina->sucio = 0; // ya está sincronizada
        }

        // Liberar el marco para nueva asignación
        pagina->presencia = 0;
        pagina->id_marco = -1;
        marco->libre = 1;
    }

    // Actualizamos el puntero global
    *puntero = puntero_aux;

    return info_reemplazo;
}


void mover_puntero(t_list *tablas_paginas, t_puntero *puntero_aux)
{

    t_tabla_paginas* tabla_actual = list_get(tablas_paginas, puntero_aux->indice_tabla);
    if (puntero_aux->numero_pagina == list_size(tabla_actual->paginas) - 1)
    {
        puntero_aux->numero_pagina = 0;
        if (puntero_aux->indice_tabla == list_size(tablas_paginas) - 1)
        {
            puntero_aux->indice_tabla = 0;
        }
        else
        {
            puntero_aux->indice_tabla++;
        }
    }
    else
    {
        puntero_aux->numero_pagina++;
    }
}

void actualizar_lru(t_list *tablas_paginas, t_entrada_pagina *pagina)
{
    t_tabla_paginas *tabla_paginas_aux;
    t_entrada_pagina *pagina_aux;
    for (int i = 0; i < list_size(tablas_paginas); i++)
    {
        tabla_paginas_aux = list_get(tablas_paginas, i);
        for (int j = 0; j < list_size(tabla_paginas_aux->paginas); j++)
        {
            pagina_aux = list_get(tabla_paginas_aux->paginas, j);

            if (pagina_aux != pagina && pagina_aux->presencia)
            {
                pagina_aux->ultima_referencia++;
            }
        }
    }
}

void actualizar_clock_m(t_entrada_pagina *pagina)
{
    pagina->uso = 1;
}

void asignar_marco(t_list *marcos, t_list *tablas_paginas, t_tabla_paginas *tabla_paginas, t_entrada_pagina *pagina, char *contenido,
                   t_log *logger, int conexion_storage, int tamanio_memoria, int tamanio_pagina, char *algoritmo, t_puntero *puntero, int query_id)
{
    t_marco_pagina *marco_cargado = obtener_marco_libre(marcos, tamanio_memoria / tamanio_pagina);

    if (marco_cargado == NULL)
    {
        t_reemplazo* reemplazo = reemplazar_pagina(
            marcos, algoritmo, tablas_paginas, contenido, conexion_storage,
            tamanio_pagina, puntero, logger);

        log_info(logger,
                 "Query %d: Se libera el Marco: %d perteneciente al - File: %s - Tag: %s",
                 query_id, reemplazo->marco_liberado,
                 reemplazo->file_viejo, reemplazo->tag_viejo);

        log_info(logger,
                 "## Query %d: Se reemplaza la página %s:%s/%d por la %s:%s/%d",
                 query_id,
                 reemplazo->file_viejo, reemplazo->tag_viejo, reemplazo->num_pag_vieja,
                 tabla_paginas->nombre_file, tabla_paginas->nombre_tag, pagina->numero_pagina);

        marco_cargado = reemplazo->marco_nuevo;
    }

    memset(marco_cargado->inicio_marco, 0, tamanio_pagina);
    memcpy(marco_cargado->inicio_marco, contenido, tamanio_pagina);

    pagina->id_marco = marco_cargado->id_marco;
    pagina->presencia = 1;
    pagina->sucio = 0;
    pagina->query_id = query_id; 

    log_info(logger,
             "Query %d: Se asigna el Marco: %d a la Página: %d perteneciente al - File: %s - Tag: %s",
             query_id, marco_cargado->id_marco,
             pagina->numero_pagina, tabla_paginas->nombre_file, tabla_paginas->nombre_tag);

    log_info(logger,
             "Query %d: - Memoria Add - File: %s - Tag: %s - Pagina: %d - Marco: %d",
             query_id, tabla_paginas->nombre_file, tabla_paginas->nombre_tag,
             pagina->numero_pagina, marco_cargado->id_marco);

    marco_cargado->libre = 0;

    if (string_equals_ignore_case(algoritmo, "lru"))
    {
        actualizar_lru(tablas_paginas, pagina);
    }
    else if (string_equals_ignore_case(algoritmo, "clock-m"))
    {
        actualizar_clock_m(pagina);
    }
}

t_reemplazo* reemplazar_pagina(t_list *marcos, char *algoritmo, t_list *tablas_paginas, char *contenido_nuevo, int conexion_storage, int tamanio_pagina, t_puntero *puntero, t_log* logger)
{
    // Liberar un marco según el algoritmo (LRU o CLOCK-M)
    t_reemplazo* victima = liberar_marco(marcos, algoritmo, tablas_paginas, conexion_storage, tamanio_pagina, puntero);
    t_marco_pagina* marco_reemplazado = list_get(marcos, victima->marco_liberado);

    if (victima == NULL) {
        log_error(logger, "Error: No se pudo liberar un marco.");
        abort();
    }

    // Reutilizar ese marco para el nuevo contenido
    memset(marco_reemplazado->inicio_marco, 0, tamanio_pagina);
    memcpy(marco_reemplazado->inicio_marco, contenido_nuevo, tamanio_pagina);
    marco_reemplazado->libre = 0;

    // Retornar la info del reemplazo
    return victima;
}