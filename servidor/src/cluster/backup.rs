//! Módulo de backup y restauración de base de datos para nodos Redis Cluster.
//!
//! Este módulo provee funciones para realizar backups periódicos automáticos del estado
//! del nodo en archivos `.bkp`, así como la capacidad de restaurar el contenido de la
//! base de datos desde un archivo de backup previamente generado.
//!
//! Los archivos de backup se nombran con el ID del nodo y un timestamp, por ejemplo:
//! `nodo_1_2025-06-21_17-00-00.bkp`. Además, se mantiene un archivo `*_ultimo.bkp`
//! con el backup más reciente para facilitar la restauración manual.

use crate::cluster::nodo::Nodo;
use crate::infrastructure::Infrastructure;
use chrono::Local;
use std::fs::{File, copy};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// Inicia un hilo que realiza backups periódicos de la base de datos del nodo.
///
/// Cada backup se guarda como un archivo `.bkp` con un timestamp único, y también se actualiza
/// un archivo con el sufijo `_ultimo.bkp` que siempre contiene el backup más reciente.
///
/// # Argumentos
/// * `nodo` - Referencia compartida al nodo del que se desea respaldar la base de datos.
/// * `intervalo_secs` - Intervalo de tiempo entre backups consecutivos, en segundos.
///
/// # Ejemplo
/// ```text
/// let nodo = Arc::new(Mutex::new(Nodo::new(...)));
/// iniciar_backup_periodico(nodo.clone(), 300); // Backup cada 5 minutos
/// ```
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

/// Restaura el contenido de la base de datos del nodo desde un archivo de backup.
///
/// Esta función intenta abrir el archivo indicado y cargar los datos utilizando el método
/// `Infrastructure::load`, reemplazando completamente el contenido de la base de datos actual.
///
/// # Argumentos
/// * `nodo` - Referencia compartida al nodo al que se le restaurará la base de datos.
/// * `ruta` - Ruta al archivo de backup `.bkp` desde donde se desea cargar el estado.
///
/// # Ejemplo
/// ```text
/// restaurar_backup_desde_archivo(nodo.clone(), "./nodo_1_ultimo.bkp");
/// ```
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
