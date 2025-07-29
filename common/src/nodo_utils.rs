use std::fs;
use std::path::{Path, PathBuf};

/// Detecta si el proceso se está ejecutando dentro de un contenedor Docker.
fn corriendo_en_docker() -> bool {
    if let Ok(cgroup) = fs::read_to_string("/proc/1/cgroup") {
        cgroup.contains("docker") || cgroup.contains("containerd")
    } else {
        false
    }
}

/// Devuelve una lista de nodos master leyendo archivos de configuración en /nodos.
/// Cada nodo se representa como una tupla (id, "ip:puerto").
pub fn cargar_nodos_master() -> Vec<(String, String)> {
    let mut masters = Vec::new();

    // Ruta relativa al raíz del proyecto
    let ruta_base: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("../nodos");
    println!("[DEBUG] Buscando nodos en: {}", ruta_base.display());

    let en_docker = corriendo_en_docker();
    if en_docker {
        println!("[DEBUG] Ejecutando dentro de Docker: activando reemplazo de IP");
    }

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

                if es_master && !id.is_empty() && !ip.is_empty() && !puerto.is_empty() {
                    if en_docker && ip == "127.0.0.1" {
                        println!("[DEBUG] Reemplazando IP 127.0.0.1 por nombre de contenedor '{}'", id);
                        ip = id.clone();
                    }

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
