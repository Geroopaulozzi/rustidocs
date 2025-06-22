use common::element::Element;
use servidor::cluster::backup::{iniciar_backup_periodico, restaurar_backup_desde_archivo};
use servidor::cluster::nodo::Nodo;
use std::fs::remove_file;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[test]
fn test_backup_y_restauracion() {
    let nodo_id = "nodo_test";
    let archivo_backup = format!("{}_ultimo.bkp", nodo_id);
    let _ = remove_file(&archivo_backup);

    // 1. Crear nodo con datos
    let nodo = Arc::new(Mutex::new(Nodo::new(
        nodo_id,
        "127.0.0.1".parse().unwrap(),
        7000,
        17000,
        true,
        "/tmp/test_backup_y_restauracion.log".to_string(),
        false,
    )));
    {
        let n = nodo.lock().unwrap();
        n.db.write().unwrap().insert(
            "clave1".to_string(),
            Element::RedisString("valor1".to_string()),
        );
    }

    // 2. Iniciar backup y esperar
    iniciar_backup_periodico(Arc::clone(&nodo), 2);
    thread::sleep(Duration::from_secs(4));

    assert!(
        std::fs::metadata(&archivo_backup).is_ok(),
        "Backup no generado"
    );

    // 3. Simular apagado y restauración
    let nodo_restaurado = Arc::new(Mutex::new(Nodo::new(
        nodo_id,
        "127.0.0.1".parse().unwrap(),
        7001,
        17001,
        true,
        "/tmp/test_backup_y_restauracion.log".to_string(),
        false,
    )));
    restaurar_backup_desde_archivo(Arc::clone(&nodo_restaurado), &archivo_backup);

    let n = nodo_restaurado.lock().unwrap();
    let db_guard = n.db.read().unwrap();
    let val = db_guard.get("clave1").unwrap();
    assert_eq!(val, &Element::RedisString("valor1".to_string()));
}
