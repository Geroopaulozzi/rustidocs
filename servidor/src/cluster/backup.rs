use crate::cluster::nodo::Nodo;
use chrono::Local;
use std::fs::{File, copy};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub fn iniciar_backup_periodico(nodo: Arc<Mutex<Nodo>>) {
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(3600)); // cadaa(10 para test)

            let (id, db_arc) = match nodo.lock() {
                Ok(nodo_guard) => (nodo_guard.info.id.clone(), nodo_guard.db.clone()),
                Err(e) => {
                    eprintln!("[BACKUP] Error obteniendo lock del nodo: {}", e);
                    continue;
                }
            };

            let now = Local::now();
            let timestamp = now.format("%Y-%m-%d_%H-%M-%S").to_string();
            let backup_file = format!("{}_{}.bkp", id, timestamp);

            match File::create(&backup_file) {
                Ok(mut file) => match db_arc.read() {
                    Ok(db) => match db.dump(&mut file) {
                        Ok(_) => {
                            println!("[{}] Backup exitoso en {}", id, backup_file);
                            let latest = format!("{}_ultimo.bkp", id);
                            if let Err(e) = copy(&backup_file, &latest) {
                                eprintln!("[{}] Error copiando backup a último: {}", id, e);
                            }
                        }
                        Err(e) => eprintln!("[{}] Error en dump: {:?}", id, e),
                    },
                    Err(e) => eprintln!("[{}] Error en read-lock de DB: {}", id, e),
                },
                Err(e) => eprintln!("[{}] No se pudo crear el archivo de backup: {}", id, e),
            }
        }
    });
}
