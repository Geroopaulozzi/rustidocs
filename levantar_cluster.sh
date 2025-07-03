#!/bin/bash

# Ruta base (ajustá si tu estructura cambia)
BASE_DIR="$(pwd)"
CONFIG_DIR="$BASE_DIR/nodos"
BIN_DIR="$BASE_DIR/target/debug"
DATA_DIR="$BASE_DIR/data"

echo base_dir"$BASE_DIR"
echo config_dir"$CONFIG_DIR"
echo bin_dir"$BIN_DIR"

# Si se pasó --manager y existe la carpeta data, eliminarla
if [[ "$1" == "--manager" && -d "$DATA_DIR" ]]; then
    echo "[INFO] Se detectó la carpeta 'data' y se pasó --manager. Eliminando '$DATA_DIR'..."
    rm -rf "$DATA_DIR"
fi

# Ejecutar nodo en una terminal nueva
levantar_nodo() {
    local conf="$1"
    gnome-terminal -- bash -c "echo Ejecutando $conf; cd \"$BASE_DIR\"; cargo run --bin nodo_main -- \"$conf\"; exec bash"
}

# 1. Levantar todos los nodos en terminales separadas
for conf in "$CONFIG_DIR"/*.conf; do
    levantar_nodo "$conf"
    sleep 0.3
done

# 2. Esperar unos segundos a que se inicien los nodos
echo "[INFO] Esperando 5 segundos a que se inicien los nodos..."
sleep 5

# 3. Si se pasó un argumento, ejecutar cluster_manager
if [[ "$1" == "--manager" ]]; then
    echo "[INFO] Ejecutando cluster_manager..."
    gnome-terminal -- bash -c "cd \"$BASE_DIR\"; cargo run --bin cluster_manager; exec bash"
else
    echo "[INFO] No se ejecutará cluster_manager (pasá --manager si querés que se ejecute)."
fi
