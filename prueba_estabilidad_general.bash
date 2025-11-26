#!/bin/bash

echo "Iniciando prueba de estabilidad general..."

BASE_DIR=$(pwd)

# Iniciar 25 instancias de Query Controls de cada query de aging en segundo plano con prioridad 20
PIDS=()
cd "$BASE_DIR/query_control"

for n in {1..25}; do
    for script in AGING_1 AGING_2 AGING_3 AGING_4; do
        ./bin/query_control query_control.config "$script" 20 &
        PIDS+=($!)
    done
done

# Esperar a las 100 queries
for pid in "${PIDS[@]}"; do
    wait "$pid"
done

echo "Prueba de estabilidad general finalizada."
