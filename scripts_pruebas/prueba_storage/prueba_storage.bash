#!/bin/bash

echo "Iniciando prueba de storage..."

BASE_DIR=$(pwd)

# Iniciar Storage
echo "Iniciando Storage en nueva terminal..."
xterm -T "STORAGE" -e "cd '$BASE_DIR/storage' && make clean && make && clear && ./bin/storage prueba_memoria_worker.config; bash" &
sleep 2

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_storage.config; bash" &
sleep 2

sleep 5
# Iniciar Worker
echo "Iniciando Worker en nueva terminal..."
xterm -T "WORKER" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_storage.config 1; bash" &
sleep 2

# Ejecutar Query Controls STORAGE_1..4 (SIN xterm)
cd "$BASE_DIR/query_control"

PIDS=()

echo "Iniciando STORAGE_1..."
./bin/query_control query_control.config STORAGE_1 0 &
PIDS+=($!)
sleep 2

echo "Iniciando STORAGE_2..."
./bin/query_control query_control.config STORAGE_2 2 &
PIDS+=($!)
sleep 2

echo "Iniciando STORAGE_3..."
./bin/query_control query_control.config STORAGE_3 4 &
PIDS+=($!)
sleep 2

echo "Iniciando STORAGE_4..."
./bin/query_control query_control.config STORAGE_4 6 &
PIDS+=($!)
sleep 2

echo
echo "Esperando finalización de las 4 queries STORAGE_1..4..."
for pid in "${PIDS[@]}"; do
    wait "$pid"
done
echo "Queries STORAGE_1..4 finalizadas."

# Pausa para validar manualmente el FS
echo
read -r -p "Validá el estado del FS. Presioná ENTER para continuar con STORAGE_5..."

# Ejecutar STORAGE_5 (SIN xterm)
echo "Iniciando STORAGE_5..."
./bin/query_control query_control.config STORAGE_5 0 &
PID_5=$!

echo "Esperando finalización de STORAGE_5..."
wait "$PID_5"

echo "STORAGE_5 finalizada."
echo "Prueba de storage completa."