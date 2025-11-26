#ifndef UTILS_H_
#define UTILS_H_

#include<stdio.h>
#include<stdlib.h>
#include<signal.h>
#include<unistd.h>
#include<sys/socket.h>
#include<netdb.h>
#include<string.h>
#include<commons/log.h>
#include<commons/string.h>
#include<commons/config.h>
#include<commons/collections/list.h>
#include<commons/collections/queue.h>
#include<assert.h>
#include<pthread.h>
#include<semaphore.h>

typedef enum
{
	MENSAJE,
	PAQUETE
} op_code;

typedef enum {
    MODULO_QUERY_CONTROL,
    MODULO_WORKER
} t_modulo;

typedef enum {
    READY,
    EXEC,
    EXIT
} t_estado_query;

typedef enum {
    CREAR_ARCHIVO,
    TRUNCAR_ARCHIVO,
    ELIMINAR_ARCHIVO,
    CREAR_TAG,
    COMMIT_TAG,
    ESCRIBIR_BLOQUE,
    LEER_BLOQUE,
    FIN_QUERY,
    QUERY_DESALOJADA,
    MENSAJE_LECTURA,
    DESALOJAR_QUERY,
    FLUSH,
    QUERY_NUEVA
} t_operacion;

typedef enum {
    ERROR_FILE_INEXISTENTE = 400,
    ERROR_TAG_INEXISTENTE,
    ERROR_FILE_PREEXISTENTE,
    ERROR_TAG_PREEXISTENTE,
    ERROR_ESPACIO_INSUFICIENTE,
    ERROR_ESCRITURA_NO_PERMITIDA,
    ERROR_LECTURA_FUERA_LIMITE,
    ERROR_ESCRITURA_FUERA_LIMITE,
    OPERACION_OK = 200
} t_respuesta_operacion;

typedef struct {
    int id;
    char* archivo_query;
    int prioridad;
    t_estado_query estado;
    int program_counter;
    char* motivo_finalizacion;
    char* motivo_desalojo;
} t_query;

typedef struct {
    int id_worker;
    int id_query;
} t_worker;

typedef struct {
    int conexion;
    t_modulo modulo;
    void* info;
} t_cliente;

typedef struct
{
	int size;
	void* stream;
} t_buffer;

typedef struct
{
	op_code codigo_operacion;
	t_buffer* buffer;
} t_paquete;

t_log* iniciar_logger(t_log_level log_level, char* modulo);
t_config* iniciar_config(char* archivo_config);
int crear_conexion(char* ip, char* puerto);
void enviar_mensaje(char* mensaje, int socket_cliente);
void enviar_int(int, int);
t_paquete* crear_paquete(void);
void agregar_a_paquete(t_paquete* paquete, void* valor, int tamanio);
void enviar_paquete(t_paquete* paquete, int socket_cliente);
void liberar_conexion(int socket_cliente);
void eliminar_paquete(t_paquete* paquete);
void* recibir_buffer(int*, int);

int iniciar_servidor(char*, t_log*);
int esperar_cliente(int);
t_list* recibir_paquete(int);
char* recibir_mensaje(int);
int recibir_int(int);
int recibir_operacion(int);

void liberar_query(void*);
void liberar_worker(void*);
void liberar_cliente(void*);
void terminar_programa(int, t_log*, t_config*);

#endif /* UTILS_H_ */