#!/usr/bin/env bash
set -euo pipefail

# ── 0. Rutas base ──────────────────────────────────────────────────────
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_DIR="$BASE_DIR/nodos"
BIN_DIR="$BASE_DIR/target/debug"      # No se usa en el script, pero lo
                                      # dejo por si compilas antes.

# ── 1. Función para lanzar un nodo en una pestaña/ventana de Konsole ──
levantar_nodo() {
  local conf="$1"
  local nombre="$(basename "$conf" .conf)"

  # --workdir : arranca en la carpeta del proyecto
  # --noclose : no cerrar la pestaña cuando el comando termina
  # --new-tab : intenta usar la misma ventana (si hay una corriendo)
  konsole --workdir "$BASE_DIR" \
          --noclose \
          --new-tab \
          -e bash -c "echo \"Ejecutando $nombre\"; cargo run --bin nodo_main -- \"$conf\""
}

# ── 2. Arrancar todos los nodos ───────────────────────────────────────
for conf in "$CONFIG_DIR"/*.conf; do
  levantar_nodo "$conf"
  sleep 0.3          # Pequeña pausa para que no compilen todos a la vez
done

# ── 3. Esperar a que inicialicen ───────────────────────────────────────
echo "[INFO] Esperando 5 s a que se inicien los nodos…"
sleep 5

# ── 4. Ejecutar el cluster_manager en otra pestaña ─────────────────────
konsole --workdir "$BASE_DIR" \
        --noclose \
        --new-tab \
        -e bash -c "echo \"Ejecutando cluster_manager\"; cargo run --bin cluster_manager"

echo "[INFO] Todo levantado. ¡Revisá las pestañas de Konsole! ✅"
