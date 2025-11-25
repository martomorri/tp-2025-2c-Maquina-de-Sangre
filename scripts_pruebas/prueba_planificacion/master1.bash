#!/bin/bash

echo "Iniciando Master..."

BASE_DIR=$(pwd)

# Iniciar Master
echo "Iniciando Master en nueva terminal..."
xterm -T "MASTER" -e "cd '$BASE_DIR/master' && make clean && make && clear && ./bin/master prueba_planificacion1.config; bash"