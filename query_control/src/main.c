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
	int puerto_master;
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
	puerto_master = config_get_int_value(config, "PUERTO_MASTER");
	log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

    logger = iniciar_logger(log_level);

    if (logger == NULL) {
		// ¡No se pudo crear el logger!
		// Terminemos el programa
		printf("No se pudo crear el logger.");
		abort();
	}

    log_debug(logger, "## Logger Iniciado");

    char puerto_str[6];
    sprintf(puerto_str, "%d", puerto_master);

    // Creamos una conexión hacia el servidor
	conexion = crear_conexion(ip_master, puerto_str);

    log_info(logger, "## Conexión al Master exitosa. IP: %s, Puerto: %d", ip_master, puerto_master);

    t_query query_enviar = query(archivo_query, prioridad);

    paquete(conexion, query_enviar);

    log_info(logger, "## Solicitud de ejecución de Query: %s, prioridad: %d", archivo_query, prioridad);

    terminar_programa(conexion, logger, config);

    return 0;
}

t_log* iniciar_logger(t_log_level log_level)
{
	t_log* nuevo_logger = log_create("query_control.log", "Modulo Query Control", true, log_level);

	return nuevo_logger;
}

t_config* iniciar_config(char* archivo_config)
{
	t_config* nuevo_config = config_create(archivo_config);

	return nuevo_config;
}

void paquete(int conexion, t_query query_enviar)
{
	t_paquete* paquete = crear_paquete();

    agregar_a_paquete(paquete, query_enviar.archivo_query, strlen(query_enviar.archivo_query) + 1);
    agregar_a_paquete(paquete, &(query_enviar.prioridad), sizeof(int));

    enviar_paquete(paquete, conexion);

    eliminar_paquete(paquete);
}

void terminar_programa(int conexion, t_log* logger, t_config* config)
{
	/* Y por ultimo, hay que liberar lo que utilizamos (conexion, log y config) 
	  con las funciones de las commons y del TP mencionadas en el enunciado */
	log_destroy(logger);
	config_destroy(config);
	liberar_conexion(conexion);
}

t_query query(char* archivo_query, int prioridad) {
    t_query query;
    query.archivo_query = archivo_query;
    query.prioridad = prioridad;
    return query;
}
