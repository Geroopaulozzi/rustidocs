use crate::cluster::nodo::Nodo;
use chrono::Local;
use std::fs::{File, copy, create_dir_all};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub fn iniciar_backup_periodico(nodo: Arc<Mutex<Nodo>>) {
    thread::spawn(move || {
        let base_path = "./data";
        let _ = create_dir_all(base_path);

        loop {
            thread::sleep(Duration::from_secs(20)); // cambiar a 20 para test si se desea

            let (id, db_arc, logger) = match nodo.lock() {
                Ok(nodo_guard) => (
                    nodo_guard.info.id.clone(),
                    nodo_guard.db.clone(),
                    nodo_guard.get_logger(),
                ),
                Err(e) => {
                    let _ = nodo.lock().map(|n| {
                        n.log_error(&format!("[BACKUP] Error obteniendo lock del nodo: {}", e));
                    });
                    continue;
                }
            };

            let nodo_path = format!("{}/{}", base_path, id);
            let _ = create_dir_all(&nodo_path);

            let now = Local::now();
            let timestamp = now.format("%Y-%m-%d_%H-%M-%S").to_string();
            let backup_file = format!("{}/{}_{}.bkp", nodo_path, id, timestamp);

            match File::create(&backup_file) {
                Ok(mut file) => {
                    match db_arc.read() {
                        Ok(db) => match db.dump(&mut file) {
                            Ok(_) => {
                                let _ = logger.send(crate::server_logger::Event::Information(
                                    format!("[{}] Backup exitoso en {}", id, backup_file),
                                ));

                                let latest = format!("{}/{}_ultimo.bkp", nodo_path, id);
                                if let Err(e) = copy(&backup_file, &latest) {
                                    let _ = logger.send(crate::server_logger::Event::ErrorEvent(
                                        format!("[{}] Error copiando backup a último: {}", id, e),
                                    ));
                                }

                                if let Ok(nodo_guard) = nodo.lock() {
                                    nodo_guard.guardar_metadata();
                                }
                            }
                            Err(e) => {
                                let _ = logger.send(crate::server_logger::Event::ErrorEvent(
                                    format!("[{}] Error en dump: {:?}", id, e),
                                ));
                            }
                        },
                        Err(e) => {
                            let _ = logger.send(crate::server_logger::Event::ErrorEvent(format!(
                                "[{}] Error en read-lock de DB: {}",
                                id, e
                            )));
                        }
                    }
                }
                Err(e) => {
                    let _ = logger.send(crate::server_logger::Event::ErrorEvent(format!(
                        "[{}] No se pudo crear el archivo de backup: {}",
                        id, e
                    )));
                }
            }
        }
    });
}
