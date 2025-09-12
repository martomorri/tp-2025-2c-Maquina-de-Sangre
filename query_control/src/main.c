#include "query_control.h"

#define NUM_ARGS 3

int main(int argc, char* argv[]) {

    if (argc-1 != NUM_ARGS) {
        printf("El numero de argumentos es incorrecto. Llegaron %d argumentos\n", argc);
        abort();
    }

    char* archivo_config = argv[1];
    char* archivo_query = argv[2];
    int prioridad = atoi(argv[3]);

    int conexion;
	char* ip_master;
	char* puerto_master;
	t_log_level log_level;

	t_log* logger;
	t_config* config;

    config = iniciar_config(archivo_config);

	if (config == NULL) {
		// ¡No se pudo crear el config!
		// Terminemos el programa
		printf("No se pudo crear el config.\n");
		abort();
	}

	// Usando el config creado previamente, leemos los valores del config
	ip_master = config_get_string_value(config, "IP_MASTER");
	puerto_master = config_get_string_value(config, "PUERTO_MASTER");
	log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

    logger = iniciar_logger(log_level, "Query Control");

    if (logger == NULL) {
		printf("No se pudo crear el logger.\n");
        config_destroy(config);
		abort();
	}

    log_debug(logger, "## Logger Iniciado");

    // Creamos una conexión hacia el servidor
	conexion = crear_conexion(ip_master, puerto_master);

    log_info(logger, "## Conexión al Master exitosa. IP: %s, Puerto: %s", ip_master, puerto_master);

    t_query_procesar query_enviar = query(archivo_query, prioridad);

    handshake_master(conexion, MODULO_QUERY_CONTROL, query_enviar);

    log_info(logger, "## Solicitud de ejecución de Query: %s, prioridad: %d", archivo_query, prioridad);

	esperar_respuesta_master(conexion, logger);

    terminar_programa(conexion, logger, config);

    return 0;
}

void handshake_master(int conexion, t_modulo modulo, t_query_procesar query_enviar)
{
	t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, &(modulo), sizeof(t_modulo));
    agregar_a_paquete(paquete, query_enviar.archivo_query, strlen(query_enviar.archivo_query) + 1);
    agregar_a_paquete(paquete, &(query_enviar.prioridad), sizeof(int));

    enviar_paquete(paquete, conexion);

    eliminar_paquete(paquete);
}

t_query_procesar query(char* archivo_query, int prioridad) {
    t_query_procesar query;
    query.archivo_query = archivo_query;
    query.prioridad = prioridad;
    return query;
}

void esperar_respuesta_master(int conexion_master, t_log* logger)
{
    while (1) {
        int cod_op = recibir_operacion(conexion_master);

        if (cod_op == -1) {
            log_error(logger, "## Master se desconectó");
            close(conexion_master);
            break;
        }

        switch (cod_op)
        {
            case PAQUETE:
                t_list* paquete = recibir_paquete(conexion_master);
                char* archivo = list_get(paquete, 0);
                char* contenido = list_get(paquete, 1);
                log_info(logger, "## Lectura realizada: Archivo %s, contenido: %s", archivo, contenido);

                list_destroy_and_destroy_elements(paquete, free);
                break;

            case MENSAJE:
                char* motivo = recibir_mensaje(conexion_master);
                log_info(logger, "## Query Finalizada - %s", motivo);

                free(motivo);
                break;
            
            default:
                log_warning(logger, "Operacion desconocida: %d", cod_op);
                close(conexion_master);
                break;
        }
    }
}
