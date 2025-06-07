use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use servidor::cluster::redis_cluster::inicializar_cluster_con_bus;
use servidor::cluster::nodo::Nodo;
use std::collections::HashSet;

use std::net::IpAddr;
use std::str::FromStr;

use servidor::cluster::nodo_info::NodoInfo;
use servidor::cluster::bus::{Bus, Mensaje};
use servidor::cluster::nodo_thread::run_nodo;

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


#[test]
fn test_slots_distribuidos_correctamente() {
    let (_bus, nodos) = inicializar_cluster_con_bus(3);

    let mut total: HashSet<u16> = HashSet::new();
    for nodo in &nodos {
        let n = nodo.lock().unwrap();
        if n.info.es_master {
            for &slot in &n.slots {
                assert!(total.insert(slot), "Slot duplicado: {}", slot);
            }
        } else {
            assert!(n.slots.is_empty(), "Las réplicas no deben tener slots");
        }
    }

    assert_eq!(total.len(), 16384, "No se cubrieron todos los slots");
}
#[test]
fn test_failover_promociona_replica() {
    let ip = IpAddr::from_str("127.0.0.1").unwrap();

    let master_id = "master";
    let replica_id = "replica";

    let master_info = NodoInfo::new(master_id, ip, 7000, 17000, true);
    let replica_info = NodoInfo::new(replica_id, ip, 7001, 17001, false);

    let master = Arc::new(Mutex::new(Nodo::new(master_id, ip, 7000, 17000, true)));
    let replica = Arc::new(Mutex::new(Nodo::new(replica_id, ip, 7001, 17001, false)));

    {
        let mut r = replica.lock().unwrap();
        r.agregar_replica(master_info.clone());
        r.tabla_nodos.insert(master_id.to_string(), master_info.clone());
    }

    // Canales
    let (tx_m, rx_m) = mpsc::channel();
    let (tx_r, rx_r) = mpsc::channel();

    let mut bus = Bus::new();
    bus.registrar_nodo(master_id, tx_m);
    bus.registrar_nodo(replica_id, tx_r);

    let bus_replica = bus.clone_bus();

    // Lanzar SOLO la réplica
    thread::spawn(move || {
        run_nodo(replica, rx_r, bus_replica);
    });

    // Esperar a que se venza el timeout y se promueva
    thread::sleep(Duration::from_millis(4000));

    // Verificar si la réplica se promovió
    let mensajes_master: Vec<_> = rx_m.try_iter().collect();

    let se_promovio = mensajes_master.iter().any(|msg| {
        matches!(msg, Mensaje::FailoverPromote { from } if from.id == replica_id)
    });

    assert!(se_promovio, "La réplica no se promocionó como master");
}