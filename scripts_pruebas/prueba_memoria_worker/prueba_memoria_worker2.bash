#!/bin/bash

echo "Iniciando prueba de memoria del worker: parte 2..."

BASE_DIR=$(pwd)

# Iniciar Storage
echo "Iniciando Storage en nueva terminal..."
xterm -T "STORAGE" -e "cd '$BASE_DIR/storage' && make clean && make && clear && ./bin/storage prueba_memoria_worker.config; bash" &
sleep 2

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_memoria_worker.config; bash" &
sleep 5

sleep 5
# Iniciar Worker
echo "Iniciando Worker en nueva terminal..."
xterm -T "WORKER" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_memoria_worker2.config 1; bash" &
sleep 2

# Ejecutar Query Control (NO en xterm)
cd "$BASE_DIR/query_control"

echo "Iniciando QUERY MEMORIA_WORKER_2..."
./bin/query_control query_control.config MEMORIA_WORKER_2 0 &
PID_QC=$!

echo "Esperando a que finalice la Query..."
wait "$PID_QC"
echo "Query MEMORIA_WORKER_2 finalizada."

echo "Prueba de memoria del worker completa."