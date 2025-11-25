#!/bin/bash

echo "Iniciando prueba de planificación: parte 2..."

BASE_DIR=$(pwd)

# Iniciar Storage
echo "Iniciando Storage en nueva terminal..."
xterm -T "STORAGE" -e "cd '$BASE_DIR/storage' && make clean && make && clear && ./bin/storage prueba_planificacion2.config; bash" &
sleep 2

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_planificacion2.config; bash" &
sleep 5

sleep 5
# Iniciar Workers 1 y 2
for i in {1..2}; do
    echo "Iniciando Worker $i en nueva terminal..."
    xterm -T "WORKER_$i" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_planificacion$i.config $i; bash" &
    sleep 2
done

# Ejecutar 4 Query Control AGING (sin xterm)
cd "$BASE_DIR/query_control"

PIDS=()

echo "Iniciando AGING_1..."
./bin/query_control query_control.config AGING_1 4 &
PIDS+=($!)
sleep 2

echo "Iniciando AGING_2..."
./bin/query_control query_control.config AGING_2 3 &
PIDS+=($!)
sleep 2

echo "Iniciando AGING_3..."
./bin/query_control query_control.config AGING_3 5 &
PIDS+=($!)
sleep 2

echo "Iniciando AGING_4..."
./bin/query_control query_control.config AGING_4 1 &
PIDS+=($!)
sleep 2

echo "Esperando finalización de las 4 queries AGING..."
for pid in "${PIDS[@]}"; do
    wait "$pid"
done

echo "Prueba de planificación completa."