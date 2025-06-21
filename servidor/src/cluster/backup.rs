use crate::cluster::nodo::Nodo;
use crate::infrastructure::Infrastructure;
use chrono::Local;
use std::fs::{File, copy};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub fn iniciar_backup_periodico(nodo: Arc<Mutex<Nodo>>, intervalo_secs: u64) {
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(intervalo_secs));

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

pub fn restaurar_backup_desde_archivo<P: AsRef<Path>>(nodo: Arc<Mutex<Nodo>>, ruta: P) {
    let path = ruta.as_ref();

    match File::open(path) {
        Ok(mut archivo) => match Infrastructure::load(&mut archivo) {
            Ok(backup_db) => {
                if let Ok(nodo_guard) = nodo.lock() {
                    if let Ok(mut db_guard) = nodo_guard.db.write() {
                        *db_guard = backup_db;
                        println!(
                            "[{}] Backup restaurado correctamente desde {:?}",
                            nodo_guard.info.id, path
                        );
                    } else {
                        eprintln!(
                            "[{}] No se pudo obtener el write-lock de la DB para restaurar",
                            nodo_guard.info.id
                        );
                    }
                } else {
                    eprintln!("[RESTORE] No se pudo bloquear el nodo para restaurar");
                }
            }
            Err(e) => {
                eprintln!(
                    "[RESTORE] Fallo al cargar backup desde archivo {:?}: {:?}",
                    path, e
                );
            }
        },
        Err(e) => {
            eprintln!(
                "[RESTORE] No se pudo abrir archivo de backup {:?}: {}",
                path, e
            );
        }
    }
}
