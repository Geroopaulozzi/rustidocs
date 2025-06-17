use crate::cluster::bus::{Bus, Mensaje};
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use crate::cluster::nodo_server::iniciar_tcp_server;
use crate::cluster::nodo_server::iniciar_tcp_server;
use common::element::Element;
use rand::seq::SliceRandom;
use std::sync::{Arc, Mutex, mpsc::Receiver};
use std::thread;
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT_MS: u128 = 3000;
const INTERVALO_GOSSIP_MS: u64 = 150;
const INTERVALO_GOSSIP_MS: u64 = 150;

pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, rx: Receiver<Mensaje>,  bus: Arc<Mutex<Bus>>) {
pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, rx: Receiver<Mensaje>,  bus: Arc<Mutex<Bus>>) {
    let mut ultimo_gossip = Instant::now();
    let intervalo_gossip = Duration::from_millis(INTERVALO_GOSSIP_MS);

    {
        let nodo_clonado = Arc::clone(&nodo);
        // Obtenemos el puerto de forma segura
        let puerto = if let Ok(nodo_guard) = nodo_clonado.lock() {
            nodo_guard.info.puerto_clientes
        } else {
            eprintln!("Error: no se pudo obtener el lock de Nodo para obtener el puerto");
            return;
        };

        // Obtenemos el pubsub_registry de forma segura
        let registry_clonado = if let Ok(nodo_guard) = nodo_clonado.lock() {
            Arc::clone(&nodo_guard.pubsub_registry)
        } else {
            eprintln!("Error: no se pudo obtener el lock de Nodo para obtener pubsub_registry");
            return;
        };
        let bus_clonado = Arc::clone(&bus);
        thread::spawn(move || {
            iniciar_tcp_server(nodo_clonado, puerto, registry_clonado, bus_clonado);
        });
    }

    loop {
        procesar_mensajes(&nodo, &rx, &bus);
        verificar_fallos(&nodo, &bus);
        ejecutar_gossip(&nodo, &bus, &mut ultimo_gossip, intervalo_gossip);
        procesar_mensajes(&nodo, &rx, &bus);
        verificar_fallos(&nodo, &bus);
        ejecutar_gossip(&nodo, &bus, &mut ultimo_gossip, intervalo_gossip);
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn procesar_mensajes(nodo: &Arc<Mutex<Nodo>>, rx: &Receiver<Mensaje>, bus: &Arc<Mutex<Bus>>) {
    while let Ok(msg) = rx.try_recv() {
        match msg {
            Mensaje::Meet(info) => manejar_meet(nodo, info),
            Mensaje::Ping { from, known_nodes } => manejar_ping(nodo, from, known_nodes, bus),
            Mensaje::Pong { from } => manejar_pong(nodo, from),
            Mensaje::FailoverPromote { from } => manejar_promocion(nodo, from),
            Mensaje::VoteFail {
                voter_id,
                target_id,
            } => registrar_voto(nodo, &voter_id, &target_id, bus),
            Mensaje::ReplicaSet { clave, valor } => aplicar_replicacion(nodo, clave, valor),
        }
    }
}

fn manejar_meet(nodo: &Arc<Mutex<Nodo>>, info: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] Recibí MEET de {}", n.info.id, info.id);
        n.tabla_nodos.insert(info.id.clone(), info);
    }
}

fn manejar_ping(
    nodo: &Arc<Mutex<Nodo>>,
    from: NodoInfo,
    known_nodes: Vec<NodoInfo>,
    bus: &Arc<Mutex<Bus>>,
    bus: &Arc<Mutex<Bus>>,
) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] Recibí PING de {}", n.info.id, from.id);

        if let Some(entry) = n.tabla_nodos.get_mut(&from.id) {
            entry.ultimo_ping = Instant::now();
            entry.estado = Estado::Active;
        } else {
            let mut nuevo = from.clone();
            nuevo.ultimo_ping = Instant::now();
            n.tabla_nodos.insert(from.id.clone(), nuevo);
        }

        for otro in known_nodes {
            if otro.id != n.info.id && !n.tabla_nodos.contains_key(&otro.id) {
                println!(
                    "[{}] Agrego {} a tabla_nodos por gossip",
                    n.info.id, otro.id
                );
                n.tabla_nodos.insert(otro.id.clone(), otro);
            }
        }

        if let Ok(bus) = bus.lock() {
            bus.enviar_a(
                &from.id,
                Mensaje::Pong {
                    from: n.info.clone(),
                },
            );
        }
    }
}

fn manejar_pong(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] PONG de {}", n.info.id, from.id);
        if let Some(entry) = n.tabla_nodos.get_mut(&from.id) {
            entry.estado = Estado::Active;
            entry.ultimo_ping = Instant::now();
        } else {
            n.tabla_nodos.insert(from.id.clone(), from);
        }
    }
}

fn manejar_promocion(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] PROMOTE: {} es ahora master", n.info.id, from.id);
        n.tabla_nodos.insert(from.id.clone(), from);
    }
}

fn verificar_fallos(nodo: &Arc<Mutex<Nodo>>, bus: &Arc<Mutex<Bus>>) {
fn verificar_fallos(nodo: &Arc<Mutex<Nodo>>, bus: &Arc<Mutex<Bus>>) {
    let (candidatos, id_nodo_actual): (Vec<String>, String);

    // detección de nodos PFAIL
    {
        if let Ok(mut n) = nodo.lock() {
            let now = Instant::now();
            let mut tmp = vec![];
            id_nodo_actual = n.info.id.clone();

            for (id, info) in n.tabla_nodos.iter_mut() {
                let elapsed = now.duration_since(info.ultimo_ping);
                let segundos = elapsed.as_secs();
                let millis = elapsed.subsec_millis();

                if now.duration_since(info.ultimo_ping).as_millis() > TIMEOUT_MS
                    && info.estado != Estado::Fail
                {
                    println!(
                        "[{}] Evaluando nodo {}: último ping hace {}s {}ms",
                        id_nodo_actual, id, segundos, millis
                    );
                    println!(
                        "[{}] Evaluando nodo {}: último ping hace {}s {}ms",
                        id_nodo_actual, id, segundos, millis
                    );
                    println!("[{}] Marca {} como PFAIL", id_nodo_actual, id);
                    info.estado = Estado::Pfail;
                    tmp.push(id.clone());
                }
            }

            candidatos = tmp;
        } else {
            return;
        }
    }

    // envío de votos
    {
        if let Ok(n) = nodo.lock() {
            for id in &candidatos {
                for peer_id in n.tabla_nodos.keys() {
                    if peer_id != id && peer_id != &n.info.id {
                        if let Ok(bus) = bus.lock() {
                            bus.enviar_a(
                                peer_id,
                                Mensaje::VoteFail {
                                    voter_id: n.info.id.clone(),
                                    target_id: id.clone(),
                                },
                            );
                        }
                    }
                }
            }
        }
    }
}

fn ejecutar_gossip(
    nodo: &Arc<Mutex<Nodo>>,
    bus: &Arc<Mutex<Bus>>,
    bus: &Arc<Mutex<Bus>>,
    ultimo_gossip: &mut Instant,
    intervalo: Duration,
) {
    if ultimo_gossip.elapsed() < intervalo {
        return;
    }
    *ultimo_gossip = Instant::now();

    let conocidos = if let Ok(n) = nodo.lock() {
        n.tabla_nodos
            .values()
            .filter(|info| info.id != n.info.id)
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![]
    };

    if conocidos.is_empty() {
        return;
    }

    // Selección aleatoria del destino
    let mut rng = rand::thread_rng();
    if let Some(destino) = conocidos.choose(&mut rng) {
        if let Ok(n) = nodo.lock() {
            let known_subset = n
                .tabla_nodos
                .values()
                .filter(|info| info.id != n.info.id && info.id != destino.id)
                .take(3)
                .cloned()
                .collect();

            println!("[{}] Enviando PING a {}", n.info.id, destino.id);
            if let Ok(bus) = bus.lock() {
                bus.enviar_a(
                    &destino.id,
                    Mensaje::Ping {
                        from: n.info.clone(),
                        known_nodes: known_subset,
                    },
                );
            }
        }
    }
}
fn registrar_voto(nodo: &Arc<Mutex<Nodo>>, voter: &str, target: &str, bus: &Arc<Mutex<Bus>>) {
    let (quorum, estado_actual);

    // Leer quorum y estado
    {
        let n = nodo.lock().unwrap();
        quorum = (n.tabla_nodos.len() + 1).div_ceil(2);
        estado_actual = n.tabla_nodos.get(target).map(|t| t.estado.clone());
    }

    // Insertar voto
    {
        let mut n = nodo.lock().unwrap();
        let entry = n.votos_recibidos.entry(target.to_string()).or_default();
        entry.insert(voter.to_string());

        if entry.len() >= quorum && estado_actual != Some(Estado::Fail) {
            println!(
                "[{}] Consenso alcanzado: {} está en FAIL",
                n.info.id, target
            );

            if let Some(t) = n.tabla_nodos.get_mut(target) {
                t.estado = Estado::Fail;
            }

            // Condición para promoción
            if n.replicas.iter().any(|r| r.id == target) && !n.info.es_master {
                // Verificar si soy la réplica más actualizada
                let my_offset = n
                    .tabla_nodos
                    .get(&n.info.id)
                    .map(|r| r.repl_offset)
                    .unwrap_or(0);
                let highest_offset = n
                    .replicas
                    .iter()
                    .filter(|r| r.id != n.info.id)
                    .filter_map(|r| n.tabla_nodos.get(&r.id))
                    .map(|r| r.repl_offset)
                    .max()
                    .unwrap_or(0);

                if my_offset >= highest_offset {
                    println!(
                        "[{}] Promoción automática (offset: {})",
                        n.info.id, my_offset
                    );
                    n.info.es_master = true;
                    n.replicas.clear();
                    if let Ok(bus) = bus.lock() {
                        bus.broadcast(
                            &n.info.id,
                            Mensaje::FailoverPromote {
                                from: n.info.clone(),
                            },
                        );
                    }
                } else {
                    println!(
                        "[{}] No me promuevo: offset {} < {}",
                        n.info.id, my_offset, highest_offset
                    );
                }
            }
        }
    }
}

fn aplicar_replicacion(nodo: &Arc<Mutex<Nodo>>, clave: String, valor: String) {
    if let Ok(n) = nodo.lock() {
        if let Ok(mut db) = n.db.write() {
            db.insert(clave.clone(), Element::RedisString(valor.clone()));
        } else {
            eprintln!("No se pudo obtener el lock de escritura");
        }
    }
}

// #[cfg(test)]
// mod tests {
// use super::*;
// use std::net::IpAddr;
// use std::sync::{Arc, Mutex};
// use std::thread;
// use std::time::{Duration, Instant};

// #[test]
// fn test_actualizacion_ultimo_ping() {
//     // Arrange: creamos dos nodos
//     let ip: IpAddr = "127.0.0.1".parse().unwrap();
//     let nodo_a = Arc::new(Mutex::new(Nodo::new("A", ip, 7000, 17000, true)));
//     let nodo_b = Arc::new(Mutex::new(Nodo::new("B", ip, 7001, 17001, true)));

//     // Nodo A conoce a Nodo B (para simular que ya lo conoce)
//     let initial_ultimo_ping;
//     {
//         let mut a = nodo_a.lock().unwrap();
//         let info_b = nodo_b.lock().unwrap().info.clone();
//         initial_ultimo_ping = info_b.ultimo_ping;
//         a.tabla_nodos.insert("B".to_string(), info_b);
//     }

//     println!("Esperando 5 segundos...");
//     thread::sleep(Duration::from_secs(5));

//     // Act: simulamos recibir un PING de B en A
//     let from_b = nodo_b.lock().unwrap().info.clone();
//     let known_nodes = vec![];
//     let mut dummy_bus = Bus::new();

//     manejar_ping(&nodo_a, from_b, known_nodes, &mut dummy_bus);

//     // Assert: verificamos que el ultimo_ping de B en A se haya actualizado
//     let a = nodo_a.lock().unwrap();
//     if let Some(info_b) = a.tabla_nodos.get("B") {
//         // ✅ Verificamos que efectivamente cambió
//         assert!(info_b.ultimo_ping > initial_ultimo_ping, "El ultimo_ping no fue actualizado");

//         // ✅ Verificamos que el nuevo último ping es reciente (aprox ahora)
//         let elapsed = info_b.ultimo_ping.elapsed();
//         println!("Tiempo desde nuevo ultimo_ping de B: {:.3} segundos", elapsed.as_secs_f64());
//         assert!(elapsed.as_secs_f64() < 1.0, "El nuevo ultimo_ping no es reciente");
//     } else {
//         panic!("Nodo B no encontrado en tabla de nodos de A");
//     }
// }

// #[test]
// fn test_verificar_fallos_actualiza_estado_correctamente() {
//     // Arrange
//     let ip: IpAddr = "127.0.0.1".parse().unwrap();
//     let nodo_principal = Arc::new(Mutex::new(Nodo::new("A", ip, 7000, 17000, true)));

//     // Creamos nodo B con ultimo_ping dentro del TIMEOUT
//     let mut nodo_b = NodoInfo::new("B", ip, 7001, 17001, false);
//     nodo_b.ultimo_ping = Instant::now() - Duration::from_millis(TIMEOUT_MS as u64 - 100); // reciente

//     // Creamos nodo C con ultimo_ping viejo (simulamos fallo)
//     let mut nodo_c = NodoInfo::new("C", ip, 7002, 17002, false);
//     nodo_c.ultimo_ping = Instant::now() - Duration::from_millis(TIMEOUT_MS as u64 + 100); // ya debería ser Pfail

//     {
//         let mut nodo = nodo_principal.lock().unwrap();
//         nodo.tabla_nodos.insert("B".to_string(), nodo_b);
//         nodo.tabla_nodos.insert("C".to_string(), nodo_c);
//     }

//     let mut dummy_bus = Bus::new();

//     // Act
//     verificar_fallos(&nodo_principal, &mut dummy_bus);

//     // Assert
//     let nodo = nodo_principal.lock().unwrap();
//     let estado_b = nodo.tabla_nodos.get("B").unwrap().estado.clone();
//     let estado_c = nodo.tabla_nodos.get("C").unwrap().estado.clone();

//     assert_eq!(estado_b, Estado::Active, "Nodo B no debería estar en Pfail");
//     assert_eq!(estado_c, Estado::Pfail, "Nodo C debería estar en Pfail");
// }
// }
