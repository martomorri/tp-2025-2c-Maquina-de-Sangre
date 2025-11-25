#!/bin/bash

echo "Iniciando prueba de estabilidad general..."

BASE_DIR=$(pwd)

# Iniciar Storage
echo "Iniciando Storage en nueva terminal..."
xterm -T "STORAGE" -e "cd '$BASE_DIR/storage' && make clean && make && clear && ./bin/storage prueba_estabilidad.config; bash" &
sleep 2

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_estabilidad.config; bash" &
sleep 2

# Iniciar Workers 1 y 2
for i in {1..2}; do
    echo "Iniciando Worker $i en nueva terminal..."
    xterm -T "WORKER_$i" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_estabilidad$i.config $i; bash" &
    sleep 2
done

# Iniciar 25 instancias de Query Controls de cada query de aging en segundo plano con prioridad 20
PIDS=()
cd "$BASE_DIR/query_control"

for n in {1..25}; do
    for script in AGING_1 AGING_2 AGING_3 AGING_4; do
        ./bin/query_control query_control.config "$script" 20 &
        PIDS+=($!)
    done
done

sleep 45

# Iniciar Workers 3 y 4
for i in {3..4}; do
    echo "Iniciando Worker $i en nueva terminal..."
    xterm -T "WORKER_$i" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_estabilidad$i.config $i; bash" &
    sleep 2
done

sleep 45

# Detener Workers 1 y 2
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T WORKER_1")))
kill -SIGINT $(pgrep -P $(pgrep -P $(pgrep -f "xterm -T WORKER_2")))

sleep 45

# Iniciar Workers 5 y 6
for i in {5..6}; do
    echo "Iniciando Worker $i en nueva terminal..."
    xterm -T "WORKER_$i" -e "cd '$BASE_DIR/worker' && make clean && make && clear && ./bin/worker prueba_estabilidad$i.config $i; bash" &
    sleep 2
done

# Esperar a las 100 queries
for pid in "${PIDS[@]}"; do
    wait "$pid"
done

echo "Prueba de estabilidad general finalizada."