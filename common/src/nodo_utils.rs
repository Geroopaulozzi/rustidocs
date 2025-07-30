use std::fs;
use std::path::{Path, PathBuf};

fn corriendo_en_docker() -> bool {
    std::env::var("EN_DOCKER").unwrap_or_default() == "1"
}

/// Devuelve una lista de nodos master disponibles leyendo los archivos de configuración en /nodos.
/// Cada nodo se representa como una tupla (id, "ip:puerto").
pub fn cargar_nodos_master() -> Vec<(String, String)> {
    let mut masters = Vec::new();
    let en_docker = corriendo_en_docker();

    println!("[DEBUG] corriendo_en_docker(): {}", en_docker);

    // Ruta relativa al raíz del proyecto
    let ruta_base: PathBuf = if en_docker {
        PathBuf::from("/app/nodos")
    } else {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../nodos")
    };

    println!("[DEBUG] Buscando nodos en: {}", ruta_base.display());

    if let Ok(entries) = fs::read_dir(&ruta_base) {
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }

            if let Ok(content) = fs::read_to_string(&path) {
                let mut id = String::new();
                let mut ip = String::new();
                let mut puerto = String::new();
                let mut es_master = false;

                for line in content.lines() {
                    let mut parts = line.split_whitespace();
                    if let (Some(k), Some(v)) = (parts.next(), parts.next()) {
                        match k {
                            "node_id" => id = v.to_string(),
                            "ip" => ip = v.to_string(),
                            "puerto_clientes" => puerto = v.to_string(),
                            "es_master" if v == "true" => es_master = true,
                            _ => {}
                        }
                    }
                }

                // 👇 Reemplazo de IP si estamos en Docker
                if en_docker && ip == "127.0.0.1" && !id.is_empty() {
                    ip = id.clone(); // usa el nombre del nodo como host DNS interno
                }

                if es_master && !id.is_empty() && !ip.is_empty() && !puerto.is_empty() {
                    let direccion = format!("{}:{}", ip, puerto);
                    println!("[DEBUG] Nodo master detectado: {} ({})", id, direccion);
                    masters.push((id, direccion));
                }
            }
        }
    } else {
        println!(
            "[WARN] No se pudo leer la carpeta de nodos: {}",
            ruta_base.display()
        );
    }

    masters
}
