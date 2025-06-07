use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use servidor::cluster::redis_cluster::inicializar_cluster_con_bus;
use servidor::cluster::nodo::Nodo;


#[test]
fn test_estado_gossip_despues_de_15_segundos() {
    let (bus, nodos) = inicializar_cluster_con_bus(3);

    println!("Cluster inicializado, esperando 15 segundos para gossip...");
    thread::sleep(Duration::from_secs(15));
    println!("Tiempo de espera finalizado. Evaluando estado de los nodos:\n");

    for nodo_arc in &nodos {
        let nodo = nodo_arc.lock().unwrap();
        let conocidos = nodo.tabla_nodos.len();

        println!("Nodo ID: {}", nodo.info.id);
        println!("  Es master: {}", nodo.info.es_master);
        println!("  Total conocidos: {}", conocidos);
        println!("  Lista de conocidos:");
        for (id, info) in &nodo.tabla_nodos {
            println!("    - {} (master: {}, estado: {:?})", id, info.es_master, info.estado);
        }
        println!();
        
        // Solo ponemos un assert de mínimo para detectar nodos aislados
        assert!(conocidos >= 8, "Nodo {} conoce muy pocos nodos", nodo.info.id);
    }

    println!("Test completado después de 15 segundos.");
}