#!/bin/bash

echo "Iniciando prueba de memoria del worker: parte 1..."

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
xterm -T "WORKER" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_memoria_worker1.config 1; bash" &
sleep 2

# Ejecutar Query Control (NO en xterm)
cd "$BASE_DIR/query_control"

echo "Iniciando QUERY MEMORIA_WORKER..."
./bin/query_control query_control.config MEMORIA_WORKER 0 &
PID_QC=$!

echo "Esperando a que finalice la Query..."
wait "$PID_QC"
echo "Query MEMORIA_WORKER finalizada."

echo
read -p "Parte 1 finalizada. Presioná ENTER para iniciar la parte 2..."

kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T MASTER")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T STORAGE")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T WORKER_1")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T WORKER_2")))

echo "Procesos detenidos. Continuando con parte 2..."

# Ejecutar automáticamente la parte 2
bash "$BASE_DIR/prueba_memoria_worker_parte2.bash"