#!/bin/bash

echo "Iniciando prueba de planificación: parte 1..."

BASE_DIR=$(pwd)

# Iniciar Storage
echo "Iniciando Storage en nueva terminal..."
xterm -T "STORAGE" -e "cd '$BASE_DIR/storage' && make clean && make && clear && ./bin/storage prueba_planificacion1.config; bash" &
sleep 5

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_planificacion1.config; bash" &
sleep 5

sleep 5
# Iniciar Workers 1 y 2
for i in {1..2}; do
    echo "Iniciando Worker $i en nueva terminal..."
    xterm -T "WORKER_$i" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_planificacion$i.config $i; bash" &
    sleep 2
done

# Ejecutar las 4 Query Control FIFO (NO usar xterm)
cd "$BASE_DIR/query_control"

PIDS=()

echo "Iniciando FIFO_1..."
./bin/query_control query_control.config FIFO_1 4 &
PIDS+=($!)
sleep 2

echo "Iniciando FIFO_2..."
./bin/query_control query_control.config FIFO_2 3 &
PIDS+=($!)
sleep 2

echo "Iniciando FIFO_3..."
./bin/query_control query_control.config FIFO_3 5 &
PIDS+=($!)
sleep 2

echo "Iniciando FIFO_4..."
./bin/query_control query_control.config FIFO_4 1 &
PIDS+=($!)
sleep 2

echo "Esperando finalización de las 4 queries FIFO..."
for pid in "${PIDS[@]}"; do
    wait "$pid"
done
echo "Las 4 queries FIFO finalizaron."

echo
read -p "Parte 1 finalizada. Presioná ENTER para continuar con parte 2..."

kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T MASTER")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T STORAGE")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T WORKER_1")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T WORKER_2")))

echo "Procesos detenidos. Continuando con parte 2..."

bash "$BASE_DIR/prueba_planificacion2.bash"