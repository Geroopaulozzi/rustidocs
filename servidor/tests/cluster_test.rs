use servidor::cluster::bus::{Bus, Mensaje};
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_info::NodoInfo;
use servidor::cluster::nodo_thread::run_nodo;
use servidor::cluster::redis_cluster::inicializar_cluster_con_bus;
use std::collections::HashSet;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use crc16::*;

#[test]
fn test_estado_gossip_despues_de_15_segundos() {
    let (_bus, nodos) = inicializar_cluster_con_bus(3);  // Suponiendo 3 nodos

    println!("Cluster inicializado, esperando 5 segundos para gossip...");
    thread::sleep(Duration::from_secs(5));
    println!("Tiempo de espera finalizado. Evaluando estado de los nodos:\n");

    for nodo_arc in &nodos {
        let nodo = nodo_arc.lock().unwrap();
        let conocidos = nodo.tabla_nodos.len();

        println!("Nodo ID: {}", nodo.info.id);
        println!("  Es master: {}", nodo.info.es_master);
        println!("  Total conocidos: {}", conocidos);
        println!("  Lista de conocidos:");

        for (id, info) in &nodo.tabla_nodos {
            let duracion = info.ultimo_ping.elapsed();
            let segundos = duracion.as_secs();
            let millis = duracion.subsec_millis();

            println!(
                "    - {} (master: {}, estado: {:?}, ultimo_ping: {}s {}ms)",
                id, info.es_master, info.estado, segundos, millis
            );
        }
        println!();

        // Ajustamos el assert: si tengo 3 nodos total, debería conocer 2
        assert!(
            conocidos >= 2,
            "Nodo {} conoce muy pocos nodos",
            nodo.info.id
        );
    }

    println!("Test completado después de 5 segundos.");
}


// #[test]
// fn test_slots_distribuidos_correctamente() {
//     let (_bus, nodos) = inicializar_cluster_con_bus(3);

//     let mut total: HashSet<u16> = HashSet::new();
//     for nodo in &nodos {
//         let n = nodo.lock().unwrap();
//         if n.info.es_master {
//             for &slot in &n.slots {
//                 assert!(total.insert(slot), "Slot duplicado: {}", slot);
//             }
//         } else {
//             assert!(n.slots.is_empty(), "Las réplicas no deben tener slots");
//         }
//     }

//     assert_eq!(total.len(), 16384, "No se cubrieron todos los slots");
// }
// #[test]
// fn test_promueve_replica_mas_actualizada() {
//     let ip = IpAddr::from([127, 0, 0, 1]);

//     // Master
//     let master_id = "master";
//     let master_info = NodoInfo::new(master_id, ip, 7000, 17000, true);

//     // Réplica con menor offset
//     let r1_id = "r1";
//     let mut r1_info = NodoInfo::new(r1_id, ip, 7001, 17001, false);
//     r1_info.repl_offset = 5;

//     // Réplica con mayor offset
//     let r2_id = "r2";
//     let mut r2_info = NodoInfo::new(r2_id, ip, 7002, 17002, false);
//     r2_info.repl_offset = 20;

//     // Nodo réplica R2 (el que debería promoverse)
//     let r2 = Arc::new(Mutex::new(Nodo::new(r2_id, ip, 7002, 17002, false)));
//     {
//         let mut n = r2.lock().unwrap();
//         n.replicas.push(master_info.clone());
//         n.tabla_nodos
//             .insert(master_id.to_string(), master_info.clone());
//         n.tabla_nodos.insert(r1_id.to_string(), r1_info.clone());
//         n.tabla_nodos.insert(r2_id.to_string(), r2_info.clone()); // Se incluye a sí mismo
//     }

//     // Bus y canales
//     let (tx_m, rx_m) = mpsc::channel();
//     let (tx_r2, rx_r2) = mpsc::channel();
//     let mut bus = Bus::new();
//     bus.registrar_nodo(master_id, tx_m);
//     bus.registrar_nodo(r2_id, tx_r2);

//     let bus_clonado = bus.clone_bus();

//     // Correr el nodo en otro hilo
//     thread::spawn(move || {
//         run_nodo(r2, rx_r2, bus_clonado);
//     });

//     // Enviar suficientes votos de fallo para master
//     for i in 0..3 {
//         let voter_id = format!("peer_{}", i);
//         bus.enviar_a(
//             r2_id,
//             Mensaje::VoteFail {
//                 voter_id,
//                 target_id: master_id.to_string(),
//             },
//         );
//     }

//     thread::sleep(Duration::from_secs(2));

//     let mensajes_master: Vec<_> = rx_m.try_iter().collect();
//     let promovio = mensajes_master
//         .iter()
//         .any(|msg| matches!(msg, Mensaje::FailoverPromote { from } if from.id == r2_id));

//     assert!(promovio, "La réplica con mayor offset no fue promovida");
// }

// #[test]
// fn test_set_envia_mensaje_a_replicas() {
//     // Setup nodo master
//     let ip = IpAddr::from_str("127.0.0.1").unwrap();
//     let mut nodo = Nodo::new("master", ip, 7000, 17000, true);

//     // Calcular slot real para la clave
//     let slot = State::<XMODEM>::calculate(b"clave1") % 16384;
//     nodo.set_slots(vec![slot]); // Ahora acepta la clave

//     // Setup réplica y bus
//     let (tx, rx) = mpsc::channel();
//     let replica_info = NodoInfo::new("replica1", ip, 7001, 17001, false);
//     nodo.agregar_replica(replica_info.clone());

//     let mut bus = Bus::new();
//     bus.registrar_nodo("replica1", tx);

//     // Ejecutar comando SET
//     let resultado = nodo.manejar_comando("clave1", "SET", Some("valor1".to_string()), &mut bus);

//     // Verificar respuesta del SET
//     assert_eq!(resultado, "OK");

//     // Verificar que se insertó el dato localmente
//     let almacenado = nodo.db.get("clave1").unwrap().to_string();
//     assert_eq!(almacenado, "valor1");

//     // Verificar que se incrementó el offset
//     assert_eq!(nodo.info.repl_offset, 1);

//     // Verificar que se envió el mensaje a la réplica
//     match rx.try_recv() {
//         Ok(Mensaje::ReplicaSet { clave, valor }) => {
//             assert_eq!(clave, "clave1");
//             assert_eq!(valor, "valor1");
//         }
//         _ => panic!("No se recibió mensaje ReplicaSet correcto"),
//     }
// }
