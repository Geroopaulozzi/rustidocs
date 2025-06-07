use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};
use crate::cluster::bus::{Bus, Mensaje};

use crate::cluster::nodo::Nodo; 
use crate::cluster::nodo_info::NodoInfo;
use std::sync::{Arc, Mutex};

pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, rx: Receiver<Mensaje>, mut bus: Bus) {
    let mut ultimo_gossip = Instant::now();
    let intervalo_gossip = Duration::from_millis(300);
    loop {
        // Procesar mensajes
        while let Ok(msg) = rx.try_recv() {
            match msg {
                Mensaje::Meet(info) => {
                    if let Ok(mut nodo_locked) = nodo.lock() {
                        println!("[{}] Recibí MEET de {}", nodo_locked.info.id, info.id);
                        nodo_locked.tabla_nodos.insert(info.id.clone(), info.clone());
                    } else {
                        eprintln!("Error al lockear nodo en MEET");
                    }
                }

                Mensaje::Ping { from, known_nodes } => {
                    if let Ok(mut nodo_locked) = nodo.lock() {
                        println!("[{}] Recibí PING de {}", nodo_locked.info.id, from.id);
                        nodo_locked.tabla_nodos.insert(from.id.clone(), from.clone());

                        for otro in known_nodes {
                            if otro.id != nodo_locked.info.id && !nodo_locked.tabla_nodos.contains_key(&otro.id) {
                                println!("[{}] Agrego {} a tabla_nodos por gossip", nodo_locked.info.id, otro.id);
                                nodo_locked.tabla_nodos.insert(otro.id.clone(), otro);
                            }
                        }

                        bus.enviar_a(&from.id, Mensaje::Pong { from: nodo_locked.info.clone() });
                    } else {
                        eprintln!("Error al lockear nodo en PING");
                    }
                }

                Mensaje::Pong { from } => {
                    if let Ok(mut nodo_locked) = nodo.lock() {
                        println!("[{}] Recibí PONG de {}", nodo_locked.info.id, from.id);
                        nodo_locked.tabla_nodos.insert(from.id.clone(), from);
                    } else {
                        eprintln!("Error al lockear nodo en PONG");
                    }
                }
            }
        }

        // Enviar gossip periódicamente
        if ultimo_gossip.elapsed() >= intervalo_gossip {
            ultimo_gossip = Instant::now();

            let conocidos = if let Ok(nodo_locked) = nodo.lock() {
                let conocidos: Vec<NodoInfo> = nodo_locked
                    .tabla_nodos
                    .values()
                    .filter(|info| info.id != nodo_locked.info.id)
                    .cloned()
                    .collect();
                conocidos
            } else {
                eprintln!("Error al lockear nodo en envío gossip");
                vec![]
            };

            if let Some(destino) = conocidos.into_iter().last() {
                if let Ok(nodo_locked) = nodo.lock() {
                    let known_subset = nodo_locked.tabla_nodos
                        .values()
                        .filter(|info| info.id != nodo_locked.info.id && info.id != destino.id)
                        .cloned()
                        .take(3)
                        .collect();

                    println!("[{}] Enviando PING a {}", nodo_locked.info.id, destino.id);
                    bus.enviar_a(&destino.id, Mensaje::Ping {
                        from: nodo_locked.info.clone(),
                        known_nodes: known_subset,
                    });
                } else {
                    eprintln!("Error al lockear nodo en armado de PING");
                }
            }
        }

        std::thread::sleep(Duration::from_millis(50));
    }
}
