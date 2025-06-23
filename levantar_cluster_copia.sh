
# Ruta base (ajustá si tu estructura cambia)
BASE_DIR="$(pwd)"
CONFIG_DIR="$BASE_DIR/nodos"
BIN_DIR="$BASE_DIR/target/debug"
echo base_dir"$BASE_DIR"
echo config_dir"$CONFIG_DIR"
echo bin_dir"$BIN_DIR"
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

# 2. Esperar unos segundos a que todos levanten
echo "[INFO] Esperando 5 segundos a que se inicien los nodos..."
sleep 5

# 3. Ejecutar cluster_manager en una nueva terminal
gnome-terminal -- bash -c "cd \"$BASE_DIR\"; cargo run --bin cluster_manager; exec bash"
