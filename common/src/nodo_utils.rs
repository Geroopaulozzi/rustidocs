// use app::state::{AppState, Vista};
// use crate::errors::Error;
// use egui::Context;
use std::fs;
use std::path::{Path, PathBuf};

/// Devuelve una lista de nodos master disponibles leyendo los archivos de configuración en /nodos.
/// Cada nodo se representa como una tupla (id, "ip:puerto").
pub fn cargar_nodos_master() -> Vec<(String, String)> {
    let mut masters = Vec::new();

    // Ruta relativa al raíz del proyecto
    let ruta_base: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR")).join("../nodos");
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

// pub fn mostrar(ctx: &Context, state: &mut AppState) {
//     egui::CentralPanel::default().show(ctx, |ui| {

//         ui.heading("Conectar a un nodo master");

//         let masters = cargar_nodos_master();

//         if masters.is_empty() {
//             ui.label("No se encontraron nodos master disponibles.");
//         } else {
//             for (id, ip) in masters {
//                 if ui.button(format!("Conectar a {}", id)).clicked() {
//                     match state.cliente.conectar_a_nodo(&ip) {
//                         Ok(_) => {
//                             state.nodo_conectado = Some(id);
//                             state.vista_actual = Vista::Modo;
//                         }
//                         Err(Error::NotAuthenticated) => {
//                             state.login_error = Some(Error::NotAuthenticated.to_string());
//                             state.vista_actual = Vista::Login
//                         }
//                         Err(Error::InvalidCredentials) => {
//                             state.login_error = Some(Error::InvalidCredentials.to_string());
//                             state.vista_actual = Vista::Login
//                         }
//                         _ => {
//                             ui.label(format!("❌ Error al conectar con {}", ip));
//                         }
//                     }
//                 }
//             }
//         }
//     });
// }
