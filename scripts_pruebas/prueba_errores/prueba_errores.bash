#!/bin/bash

echo "Iniciando prueba de errores..."

BASE_DIR=$(pwd)

# Iniciar Storage
echo "Iniciando Storage en nueva terminal..."
xterm -T "STORAGE" -e "cd '$BASE_DIR/storage' && make clean && make && clear && ./bin/storage prueba_memoria_worker.config; bash" &
sleep 2

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_memoria_worker.config; bash" &
sleep 2

sleep 5
# Iniciar Worker
echo "Iniciando Worker en nueva terminal..."
xterm -T "WORKER" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_errores.config 1; bash" &
sleep 2

# Ejecutar Query Controls (SIN xterm)
cd "$BASE_DIR/query_control"

PIDS=()

echo "Iniciando ESCRITURA_ARCHIVO_COMMITED..."
./bin/query_control query_control.config ESCRITURA_ARCHIVO_COMMITED 1 &
PIDS+=($!)
sleep 2

echo "Iniciando FILE_EXISTENTE..."
./bin/query_control query_control.config FILE_EXISTENTE 1 &
PIDS+=($!)
sleep 2

echo "Iniciando LECTURA_FUERA_DEL_LIMITE..."
./bin/query_control query_control.config LECTURA_FUERA_DEL_LIMITE 1 &
PIDS+=($!)
sleep 2

echo "Iniciando TAG_EXISTENTE..."
./bin/query_control query_control.config TAG_EXISTENTE 1 &
PIDS+=($!)
sleep 2

echo
echo "Esperando que finalicen las 4 queries de errores..."

for pid in "${PIDS[@]}"; do
    wait "$pid"
done

echo
echo "Prueba de errores finalizada correctamente."