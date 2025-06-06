use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use servidor::cluster::redis_cluster::RedisCluster;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_info::NodoInfo;
use servidor::cluster::bus;
use servidor::cluster::peer;
use std::sync::atomic::{AtomicUsize};

/// Este test crea 3 nodos, inicia sus buses y se conectan con MEET.
/// Esperamos que todos respondan correctamente con MEET_ACK.
#[test]
fn test_cluster_arranca_y_almacena_nodos() {
    let cluster = RedisCluster::inicializar();

    // Dejamos tiempo suficiente para que todos los MEETs automáticos se completen
    std::thread::sleep(std::time::Duration::from_millis(1500));

    let nodos: Vec<_> = cluster.nodos.values().collect();

    for (i, nodo) in nodos.iter().enumerate() {
        if let Ok(n) = nodo.lock() {
            println!("Nodo {} conoce a {} otros nodos", n.info.id, n.tabla_nodos.len());
            // Cada nodo debería conocer al menos a 3–5, dependiendo del orden en que llegaron los MEET
            assert!(
                n.tabla_nodos.len() >= 3,
                "El nodo {} no recibió suficientes MEETs",
                n.info.id
            );
        } else {
            panic!("No se pudo bloquear el nodo {}", i);
        }
    }
}


#[test]
fn test_tablas_de_nodos_se_actualizan_automaticamente() {
    let cluster = RedisCluster::inicializar();

    // Esperar a que se completen los pings y MEETs automáticos
    std::thread::sleep(std::time::Duration::from_millis(1500));

    let nodos: Vec<(String, Arc<Mutex<Nodo>>)> = cluster.nodos.iter()
        .map(|(id, nodo)| (id.clone(), Arc::clone(nodo)))
        .collect();

    for (id, nodo) in &nodos {
        if let Ok(nodo_locked) = nodo.lock() {
            let conocidos = nodo_locked.tabla_nodos.len();
            assert!(
                conocidos >= 3,
                "Nodo {} no conoce suficientes nodos (conoce {})",
                id,
                conocidos
            );
        }
    }
}

