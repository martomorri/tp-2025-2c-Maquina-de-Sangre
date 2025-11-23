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
    int query_id;
} t_entrada_pagina;

typedef struct {
    char* nombre_file;
    char* nombre_tag;
    t_list* paginas;
} t_tabla_paginas;

typedef struct {
    int id_marco;
} t_puntero;

typedef struct {
    char* buffer;
    int direccion_fisica;
} t_buffer_direc;

typedef struct {
    int marco_liberado;
    t_marco_pagina* marco_nuevo;
    char* file_viejo;
    char* tag_viejo;
    int num_pag_vieja;
    t_tabla_paginas* tabla_vieja;
} t_reemplazo;


t_list* iniciar_memoria(int, int, t_log*);
t_tabla_paginas* obtener_tabla_paginas(char*, char*, t_list*, t_log*);
void liberar_tablas_paginas(t_list*);
t_tabla_paginas* obtener_tabla_paginas(char*, char*, t_list*, t_log*);
t_entrada_pagina* buscar_pagina(t_tabla_paginas*, int, t_log*);
t_entrada_pagina* nueva_entrada(t_tabla_paginas*, int, t_log*);
void cambiar_bit_sucio(t_tabla_paginas*, int, int, t_log*);
void cambiar_bit_presencia(t_tabla_paginas*, int, int, t_log*);
t_respuesta_operacion leer_de_memoria(t_list*, t_tabla_paginas*, int, int, int, int, int, int, char*, t_list*, t_puntero*, t_log*, int, char**);
t_respuesta_operacion pedir_pagina(char*, char*, int, int, char**, t_log*, int, int);
t_respuesta_operacion escribir_en_memoria(t_list*, t_tabla_paginas*, char*, int, int, int, int, int, char*, t_list*, t_puntero*, t_log*, int);
void asignar_marco(t_list*, t_list*, t_tabla_paginas*, t_entrada_pagina*, char*, t_log*, int, int, int, char*, t_puntero*, int);
t_marco_pagina* obtener_marco_libre(t_list*, int, t_log*);
t_reemplazo* reemplazar_pagina(t_list*, char*, t_list*, char*, int, int, t_puntero*, t_log*, int);
t_respuesta_operacion flushear_filetag(t_list*, t_tabla_paginas*, int, int, int, t_log*);
void aplicar_retardo_memoria(int);
t_reemplazo* liberar_marco(t_list*, char*, t_list*, int, int, t_puntero*, t_log*, int);
t_reemplazo* aplicar_lru(t_list*, t_list*, int, int, t_log*, int);
t_reemplazo* aplicar_clock_m(t_list*, t_list*, int, t_puntero*, int, t_log*, int);
t_entrada_pagina* encontrar_pagina_en_marco(t_list*, t_puntero*, t_tabla_paginas**, t_log*);
void mover_puntero(t_list*, t_puntero*, t_log*);
void actualizar_lru(t_list*, t_entrada_pagina*);
void actualizar_clock_m(t_entrada_pagina*);

#endif /* MEMORIA_H_*/