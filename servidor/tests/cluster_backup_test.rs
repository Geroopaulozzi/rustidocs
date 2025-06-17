use servidor::cluster::redis_cluster_bootstrap::inicializar_cluster_con_bus;
use servidor::cluster::nodo::Nodo;
use common::element::Element;
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::Duration;
use std::fs;


// para que no dure una hora en backup.rs thread::sleep(Duration::from_secs(5));
#[test]
fn test_cluster_backup_and_restore() {
    let _ = fs::remove_file("nodo_nodo_0_ultimo.bkp");
    let _ = fs::remove_file("nodo_nodo_1_ultimo.bkp");
    let _ = fs::remove_file("nodo_nodo_2_ultimo.bkp");

    let (_bus, nodos) = inicializar_cluster_con_bus(3);

    let nodo_0 = nodos[0].clone();
    {
        let mut n = nodo_0.lock().unwrap();
        n.db.insert("clave1".to_string(), Element::RedisString("valor1".to_string()));
        n.db.insert("clave2".to_string(), Element::RedisString("valor2".to_string()));
    }

    println!("Datos insertados. Esperando backup...");

    thread::sleep(Duration::from_secs(10));

    assert!(fs::metadata("nodo_nodo_0_ultimo.bkp").is_ok(), "Backup no generado");

    drop(nodos);
    drop(_bus);

    println!("Cluster apagado.");

    let (_bus2, nodos2) = inicializar_cluster_con_bus(3);
    let nodo_0_restaurado = nodos2[0].clone();

    {
        let n = nodo_0_restaurado.lock().unwrap();
        let db = &n.db;

        let val1 = db.get("clave1").unwrap();
        let val2 = db.get("clave2").unwrap();

        assert_eq!(val1, &Element::RedisString("valor1".to_string()));
        assert_eq!(val2, &Element::RedisString("valor2".to_string()));
    }

    println!("✅ Backup restaurado correctamente.");
}
