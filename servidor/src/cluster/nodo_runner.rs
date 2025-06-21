use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use crate::cluster::nodo_server::iniciar_tcp_server;
use crate::server_logger::Event;
use common::element::Element;
use rand::seq::SliceRandom;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

//const TIMEOUT_MS: u128 = 6000;
const INTERVALO_GOSSIP_MS: u64 = 50;

pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, bus: Arc<ClusterBus>) {
    let registry = match nodo.lock() {
        Ok(n) => Arc::clone(&n.pubsub_registry),
        Err(poisoned) => {
            // Aca intentamos obtener el nodo aunque el hilo este envenenado confiando que el estado interno sera regular
            let n = poisoned.into_inner();
            Arc::clone(&n.pubsub_registry)
        }
    };
    let puerto_tcp = match nodo.lock() {
        Ok(n) => n.info.puerto_clientes,
        Err(poisoned) => {
            let n = poisoned.into_inner();
            n.info.puerto_clientes
        }
    };

    let nodo_clonado = Arc::clone(&nodo);
    let registry_clonado = Arc::clone(&registry);

    thread::spawn(move || {
        iniciar_tcp_server(nodo_clonado, puerto_tcp, registry_clonado);
    });

    let mensajes: Arc<Mutex<Vec<Mensaje>>> = Arc::new(Mutex::new(Vec::new()));
    let mensajes_clone = Arc::clone(&mensajes);

    bus.iniciar_escucha(Arc::new(move |msg| {
        let mut queue = mensajes_clone
            .lock()
            .unwrap_or_else(|poisoned_q| poisoned_q.into_inner());
        queue.push(msg);
    }));

    let mut ultimo_gossip = Instant::now();

    loop {
        procesar_mensajes(&nodo, &mensajes, &bus);
        verificar_fallos(&nodo, &bus);
        ejecutar_gossip(&nodo, &bus, &mut ultimo_gossip);
        thread::sleep(Duration::from_millis(50));
    }
}

fn procesar_mensajes(
    nodo: &Arc<Mutex<Nodo>>,
    mensajes: &Arc<Mutex<Vec<Mensaje>>>,
    bus: &ClusterBus,
) {
    if let Ok(mut queue) = mensajes.lock() {
        while let Some(msg) = queue.pop() {
            match msg {
                Mensaje::Meet(info) => manejar_meet(nodo, info, bus),
                Mensaje::Ping { from, known_nodes } => manejar_ping(nodo, from, known_nodes, bus),
                Mensaje::Pong { from } => manejar_pong(nodo, from),
                Mensaje::FailoverPromote { from } => manejar_promocion(nodo, from),
                Mensaje::VoteFail {
                    voter_id,
                    target_id,
                } => registrar_voto(nodo, &voter_id, &target_id, bus),
                Mensaje::ReplicaSet { clave, valor } => aplicar_replicacion(nodo, clave, valor),
                Mensaje::AssignSlots(slots) => {
                    if let Ok(mut nodo) = nodo.lock() {
                        nodo.set_slots(slots);
                        _ = nodo.get_logger_sender().send(Event::Information(format!(
                            "[{}] Slots asignados dinámicamente",
                            nodo.info.id
                        )));
                    }
                }
                Mensaje::AssignReplica {
                    replica_id,
                    master_id,
                } => {
                    if let Ok(mut n) = nodo.lock() {
                        if n.info.id == replica_id {
                            n.info.master_id = Some(master_id.clone());
                            _ = n.get_logger_sender().send(Event::Information(format!(
                                "[{}] Ahora replica de {}",
                                n.info.id, master_id
                            )));
                        }
                    }
                }
                Mensaje::Fail { id_nodo_fallido } => {
                    manejar_mensaje_fail(nodo, &id_nodo_fallido);
                }
            }
        }
    } else if let Ok(nodo) = nodo.lock() {
        _ = nodo.get_logger_sender().send(Event::ErrorEvent(
            "ERR acceso concurrente al nodo".to_string(),
        ));
    }
}

fn manejar_meet(nodo: &Arc<Mutex<Nodo>>, info: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        if !n.tabla_nodos.contains_key(&info.id) {
            _ = n.get_logger_sender().send(Event::Information(format!(
                "[{}] Recibí MEET de {}",
                n.info.id, info.id
            )));

            n.tabla_nodos.insert(info.id.clone(), info.clone());

            let direccion = format!("{}:{}", info.ip, info.puerto_cluster);
            let _ = bus.conectar_a(&info.id, &direccion);
        }
    }
}

fn manejar_ping(
    nodo: &Arc<Mutex<Nodo>>,
    from: NodoInfo,
    known_nodes: Vec<NodoInfo>,
    bus: &ClusterBus,
) {
    if let Ok(mut n) = nodo.lock() {
        _ = n.get_logger_sender().send(Event::Information(format!(
            "[{}] Recibí PING de {}",
            n.info.id, from.id
        )));
        let mut actualizado = from.clone();
        actualizado.ultimo_ping = Instant::now();
        actualizado.estado = Estado::Active;

        // Log para depurar que el from trae los slots
        println!(
            "[{}] Recibí PING de {} con slots: {:?}",
            n.info.id,
            actualizado.id,
            &actualizado.slots[..std::cmp::min(5, actualizado.slots.len())]
        );

        n.tabla_nodos.insert(actualizado.id.clone(), actualizado);

        let direccion = format!("{}:{}", from.ip, from.puerto_cluster);
        let _ = bus.conectar_a(&from.id, &direccion);

        // Cachear id propio para evitar errores de préstamo en el closure
        let my_id = n.info.id.clone();

        // Procesar los nodos conocidos que vienen en el PING
        for otro in known_nodes {
            if otro.id != my_id {
                let entry = n.tabla_nodos.entry(otro.id.clone()).or_insert_with(|| {
                _ = n.get_logger_sender().send(Event::Information(format!(
                    "[{}] Agrego {} a tabla_nodos por gossip", my_id, otro.id
                )));
                    otro.clone()
                });

                // Siempre actualizamos info básica
                entry.slots = otro.slots.clone();
                entry.estado = otro.estado.clone();
                entry.es_master = otro.es_master;
                entry.master_id = otro.master_id.clone();

                let direccion = format!("{}:{}", otro.ip, otro.puerto_cluster);
                let _ = bus.conectar_a(&otro.id, &direccion);
            }
        }

        // Responder con un PONG
        bus.enviar_a(
            &from.id,
            &Mensaje::Pong {
                from: n.info.clone(),
            },
            Some(n.get_logger_sender()),
        );
    }
}

fn manejar_pong(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        actualizado.ultimo_ping = Instant::now();
        let mut actualizado = from.clone();
        actualizado.estado = Estado::Active;

        if !n.tabla_nodos.contains_key(&from.id) {
        _ = n.get_logger_sender().send(Event::Information(format!(
            "[{}] PONG de {}",
            n.info.id, from.id
        )));
        }

        n.tabla_nodos.insert(from.id.clone(), actualizado.clone());

        let direccion = format!("{}:{}", from.ip, from.puerto_cluster);
        let _ = bus.conectar_a(&from.id, &direccion); // <- Este bus se necesita pasar al contexto si no está
    }
}

fn manejar_promocion(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        _ = n.get_logger_sender().send(Event::ErrorEvent(format!(
            "[{}] PROMOTE: {} es ahora master",
            n.info.id, from.id
        )));

        n.tabla_nodos.insert(from.id.clone(), from);
    }
}

pub fn verificar_fallos(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus) {
    let mut nodo = nodo
        .lock()
        .unwrap_or_else(|poisoned_node| poisoned_node.into_inner());

    let quorum = nodo
        .tabla_nodos
        .values()
        .filter(|n| n.es_master && n.estado == Estado::Active)
        .count()
        / 2
        + 1;

    let claves_votadas: Vec<String> = nodo.votos_recibidos.keys().cloned().collect();

    for id_fallido in claves_votadas {
        if let (Some(votantes_set), Some(info_fallido)) = (
            nodo.votos_recibidos.get(&id_fallido).cloned(),
            nodo.tabla_nodos.get_mut(&id_fallido),
        ) {
            if info_fallido.estado != Estado::Fail
                && !info_fallido.envio_fail
                && votantes_set.len() >= quorum
            {
                info_fallido.estado = Estado::Fail;
                info_fallido.envio_fail = true;

                bus.broadcast(
                    &nodo.info.id,
                    &Mensaje::Fail {
                        id_nodo_fallido: id_fallido.clone(),
                    },
                    nodo.get_logger_sender(),
                );
                _ = nodo.get_logger_sender().send(Event::Information(format!(
                    "[{}] Nodo {} marcado como FAIL por quorum alcanzado (votos: {})",
                    nodo.info.id,
                    id_fallido,
                    votantes_set.len()
                )));
                nodo.votos_recibidos.remove(&id_fallido);
            }
        }
    }
}

fn ejecutar_gossip(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus, ultimo_gossip: &mut Instant) {
    if ultimo_gossip.elapsed() < Duration::from_millis(INTERVALO_GOSSIP_MS) {
        return;
    }
    *ultimo_gossip = Instant::now();

    let conocidos = if let Ok(n) = nodo.lock() {
        n.tabla_nodos
            .values()
            .filter(|info| info.id != n.info.id)
            .filter(|info| info.estado != Estado::Fail)
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![]
    };

    if conocidos.is_empty() {
        return;
    }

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
            _ = n.get_logger_sender().send(Event::Information(format!(
                "[{}] Enviando PING a {} con slots propios: {:?}",
                n.info.id,
                destino.id,
                &n.info.slots[..std::cmp::min(5, n.info.slots.len())]
            )));
            bus.enviar_a(
                &destino.id,
                &Mensaje::Ping {
                    from: n.info.clone(),
                    known_nodes: known_subset,
                },
                Some(n.get_logger_sender()),
            );
        }
    }
}

fn registrar_voto(nodo: &Arc<Mutex<Nodo>>, voter: &str, target: &str, bus: &ClusterBus) {
    let (quorum, estado_actual);

    {
        let n = nodo
            .lock()
            .unwrap_or_else(|poisoned_node| poisoned_node.into_inner());
        quorum = n
            .tabla_nodos
            .values()
            .filter(|i| i.es_master && i.estado == Estado::Active)
            .count()
            / 2
            + 1;
        estado_actual = n.tabla_nodos.get(target).map(|t| t.estado.clone());
    }

    {
        let mut n = nodo
            .lock()
            .unwrap_or_else(|poisoned_node| poisoned_node.into_inner());
        let logger = n.get_logger_sender();
        let entry = n.votos_recibidos.entry(target.to_string()).or_default();
        entry.insert(voter.to_string());

        if entry.len() >= quorum && estado_actual != Some(Estado::Fail) {
            _ = logger.send(Event::Information(format!(
                "[{}] Consenso alcanzado: {} está en FAIL",
                n.info.id, target
            )));

            if let Some(t) = n.tabla_nodos.get_mut(target) {
                t.estado = Estado::Fail;
            }

            if n.replicas.iter().any(|r| r.id == target) && !n.info.es_master {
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
                    _ = logger.send(Event::Information(format!(
                        "[{}] Promoción automática (offset: {})",
                        n.info.id, my_offset
                    )));
                    n.info.es_master = true;
                    n.replicas.clear();
                    bus.broadcast(
                        &n.info.id,
                        &Mensaje::FailoverPromote {
                            from: n.info.clone(),
                        },
                        n.get_logger_sender(),
                    );
                } else {
                    _ = logger.send(Event::Information(format!(
                        "[{}] No me promuevo: offset {} < {}",
                        n.info.id, my_offset, highest_offset
                    )))
                }
            }
        }
    }
}

pub fn votar_fail(nodo: &mut Nodo, id_fallido: &str, votante: &str) {
    // No votar si ya lo marcaste FAIL
    if let Some(info) = nodo.tabla_nodos.get(id_fallido) {
        if info.estado == Estado::Fail || info.envio_fail {
            return;
        }
    }

    // Solo votan masters activos
    if !nodo.info.es_master || nodo.info.estado != Estado::Active {
        return;
    }

    // Registrar voto
    nodo.votos_recibidos
        .entry(id_fallido.to_string())
        .or_default()
        .insert(votante.to_string());
    _ = nodo.get_logger_sender().send(Event::Information(format!(
        "[{}] votó que el nodo {} está en PFAIL",
        votante, id_fallido
    )));
}

pub fn manejar_mensaje_fail(nodo: &Arc<Mutex<Nodo>>, id_nodo_fallido: &str) {
    let mut nodo = nodo
        .lock()
        .unwrap_or_else(|poisoned_node| poisoned_node.into_inner());

    if let Some(info) = nodo.tabla_nodos.get_mut(id_nodo_fallido) {
        if info.estado != Estado::Fail {
            info.estado = Estado::Fail;
            info.envio_fail = true;
            _ = nodo.get_logger_sender().send(Event::ErrorEvent(format!(
                "[{}] Nodo {} marcado como FAIL tras recibir broadcast",
                nodo.info.id, id_nodo_fallido
            )));
        }
    }

    nodo.votos_recibidos.remove(id_nodo_fallido);
}

fn aplicar_replicacion(nodo: &Arc<Mutex<Nodo>>, clave: String, valor: String) {
    if let Ok(n) = nodo.lock() {
        if let Ok(mut db) = n.db.write() {
            db.insert(clave.clone(), Element::RedisString(valor.clone()));
        } else {
            _ = n.get_logger_sender().send(Event::ErrorEvent(
                "No se pudo obtener el lock de escritura".to_string(),
            ));
        }
    }
}
