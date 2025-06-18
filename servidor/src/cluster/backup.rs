use crate::cluster::nodo::Nodo;
use chrono::Local;
use std::fs::{File, copy};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub fn iniciar_backup_periodico(nodo: Arc<Mutex<Nodo>>) {
    // thread::spawn(move || {
    //     loop {
    //         thread::sleep(Duration::from_secs(3600));

    //         let (id, db_clone) = {
    //             let nodo_guard = nodo.lock().unwrap();
    //             let id = nodo_guard.info.id.clone();
    //             let db = nodo_guard.db.clone();
    //             (id, db)
    //         };

    //         let time = Local::now();
    //         let formatted_time = time.format("%Y-%m-%d_%H-%M-%S").to_string();
    //         let file_path = format!("{}_{}.bkp", id, formatted_time);

    //         match File::create(&file_path) {
    //             Ok(mut file) => match db_clone.dump(&mut file) {
    //                 Ok(_) => {
    //                     println!("[{}] Backup exitoso en {}", id, file_path);

    //                     // Actualizamos el último backup fijo
    //                     let latest_file_path = format!("{}_ultimo.bkp", id);
    //                     if let Err(e) = copy(&file_path, &latest_file_path) {
    //                         println!("[{}] Error actualizando backup último: {}", id, e);
    //                     }
    //                 }
    //                 Err(e) => println!("[{}] Error al hacer backup: {}", id, e),
    //             },
    //             Err(e) => println!("[{}] No se pudo crear archivo de backup: {}", id, e),
    //         }
    //     }
    // });
}
