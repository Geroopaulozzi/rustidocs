//! Módulo de ejecución de nodos del Redis Cluster (`nodo_runner`)
//!
//! Este módulo implementa el ciclo de vida completo de un nodo del cluster:
//! - Lanzamiento del servidor de clientes TCP.
//! - Escucha y procesamiento de mensajes internos del cluster (`MEET`, `PING`, `PONG`, `FAIL`, etc.).
//! - Ejecución del protocolo de gossip para detectar fallos.
//! - Promoción automática de réplicas ante fallos.
//! - Replicación de datos entre master y réplicas.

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

const INTERVALO_GOSSIP_MS: u64 = 50;

/// Ejecuta el ciclo de vida de un nodo del cluster.
///
/// Inicializa el servidor TCP para clientes, configura el listener de mensajes del cluster
/// y ejecuta el loop principal de procesamiento, gossip y verificación de fallos.
pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, bus: Arc<ClusterBus>) {
    // Clonar handles necesarios desde el nodo
    let registry = match nodo.lock() {
        Ok(n) => Arc::clone(&n.pubsub_registry),
        Err(poisoned) => Arc::clone(&poisoned.into_inner().pubsub_registry),
    };
    let puerto_tcp = match nodo.lock() {
        Ok(n) => n.info.puerto_clientes,
        Err(poisoned) => poisoned.into_inner().info.puerto_clientes,
    };

    // Lanzar servidor TCP en hilo separado
    let nodo_clonado = Arc::clone(&nodo);
    let registry_clonado = Arc::clone(&registry);
    thread::spawn(move || {
        iniciar_tcp_server(nodo_clonado, puerto_tcp, registry_clonado);
    });

    // Cola de mensajes entrantes del cluster
    let mensajes: Arc<Mutex<Vec<Mensaje>>> = Arc::new(Mutex::new(Vec::new()));
    let mensajes_clone = Arc::clone(&mensajes);

    // Listener del ClusterBus
    bus.iniciar_escucha(Arc::new(move |msg| {
        let mut queue = mensajes_clone.lock().unwrap_or_else(|e| e.into_inner());
        queue.push(msg);
    }));

    let mut ultimo_gossip = Instant::now();

    // Loop principal del nodo
    loop {
        procesar_mensajes(&nodo, &mensajes, &bus);
        verificar_fallos(&nodo, &bus);
        ejecutar_gossip(&nodo, &bus, &mut ultimo_gossip);
        thread::sleep(Duration::from_millis(50));
    }
}

/// Procesa mensajes del cluster acumulados en la cola.
///
/// Este nodo puede recibir instrucciones como MEET, FAIL, replicación, slots, etc.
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
                Mensaje::Pong { from } => manejar_pong(nodo, from, bus),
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

/// Maneja un mensaje MEET para conocer un nuevo nodo en el cluster.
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

/// Procesa un PING entrante, actualizando la tabla de nodos y respondiendo con PONG.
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

        n.tabla_nodos.insert(actualizado.id.clone(), actualizado);
        let direccion = format!("{}:{}", from.ip, from.puerto_cluster);
        let _ = bus.conectar_a(&from.id, &direccion);

        for otro in known_nodes {
            if otro.id != n.info.id {
                let entry = n
                    .tabla_nodos
                    .entry(otro.id.clone())
                    .or_insert_with(|| otro.clone());
                entry.slots = otro.slots.clone();
                entry.estado = otro.estado.clone();
                entry.es_master = otro.es_master;
                entry.master_id = otro.master_id.clone();

                let direccion = format!("{}:{}", otro.ip, otro.puerto_cluster);
                let _ = bus.conectar_a(&otro.id, &direccion);
            }
        }

        bus.enviar_a(
            &from.id,
            &Mensaje::Pong {
                from: n.info.clone(),
            },
            Some(n.get_logger_sender()),
        );
    }
}

/// Procesa un PONG recibido, actualizando estado y timestamp del nodo que respondió.
fn manejar_pong(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        let mut actualizado = from.clone();
        actualizado.ultimo_ping = Instant::now();
        actualizado.estado = Estado::Active;
        n.tabla_nodos.insert(from.id.clone(), actualizado);
        let direccion = format!("{}:{}", from.ip, from.puerto_cluster);
        let _ = bus.conectar_a(&from.id, &direccion);
    }
}

/// Actualiza el estado del nodo informado como promovido a master.
fn manejar_promocion(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        _ = n.get_logger_sender().send(Event::ErrorEvent(format!(
            "[{}] PROMOTE: {} es ahora master",
            n.info.id, from.id
        )));
        n.tabla_nodos.insert(from.id.clone(), from);
    }
}

/// Verifica si hay suficiente quorum para marcar un nodo como FAIL y emite broadcast.
pub fn verificar_fallos(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus) {
    let mut nodo = nodo.lock().unwrap_or_else(|e| e.into_inner());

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
                    "[{}] Nodo {} marcado como FAIL por quorum (votos: {})",
                    nodo.info.id,
                    id_fallido,
                    votantes_set.len()
                )));
                nodo.votos_recibidos.remove(&id_fallido);
            }
        }
    }
}

/// Ejecuta el protocolo de gossip para intercambiar información entre nodos conocidos.
fn ejecutar_gossip(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus, ultimo_gossip: &mut Instant) {
    if ultimo_gossip.elapsed() < Duration::from_millis(INTERVALO_GOSSIP_MS) {
        return;
    }
    *ultimo_gossip = Instant::now();

    let conocidos = if let Ok(n) = nodo.lock() {
        n.tabla_nodos
            .values()
            .filter(|info| info.id != n.info.id && info.estado != Estado::Fail)
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![]
    };

    if let Some(destino) = conocidos.choose(&mut rand::thread_rng()) {
        if let Ok(n) = nodo.lock() {
            let known_subset = n
                .tabla_nodos
                .values()
                .filter(|i| i.id != n.info.id && i.id != destino.id)
                .take(3)
                .cloned()
                .collect();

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

/// Registra un voto de FAIL emitido por un nodo y evalúa si se alcanza el quorum.
fn registrar_voto(nodo: &Arc<Mutex<Nodo>>, voter: &str, target: &str, bus: &ClusterBus) {
    let (quorum, estado_actual) = {
        let n = nodo.lock().unwrap_or_else(|e| e.into_inner());
        let q = n
            .tabla_nodos
            .values()
            .filter(|i| i.es_master && i.estado == Estado::Active)
            .count()
            / 2
            + 1;
        (q, n.tabla_nodos.get(target).map(|t| t.estado.clone()))
    };

    {
        let mut n = nodo.lock().unwrap_or_else(|e| e.into_inner());
        let entry = n.votos_recibidos.entry(target.to_string()).or_default();
        entry.insert(voter.to_string());

        if entry.len() >= quorum && estado_actual != Some(Estado::Fail) {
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
                    n.info.es_master = true;
                    n.replicas.clear();
                    bus.broadcast(
                        &n.info.id,
                        &Mensaje::FailoverPromote {
                            from: n.info.clone(),
                        },
                        n.get_logger_sender(),
                    );
                }
            }
        }
    }
}

/// Marca un nodo como FAIL tras recibir el mensaje `Fail` por broadcast.
pub fn manejar_mensaje_fail(nodo: &Arc<Mutex<Nodo>>, id_nodo_fallido: &str) {
    let mut nodo = nodo.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(info) = nodo.tabla_nodos.get_mut(id_nodo_fallido) {
        if info.estado != Estado::Fail {
            info.estado = Estado::Fail;
            info.envio_fail = true;
            _ = nodo.get_logger_sender().send(Event::ErrorEvent(format!(
                "[{}] Nodo {} marcado como FAIL tras broadcast",
                nodo.info.id, id_nodo_fallido
            )));
        }
    }
    nodo.votos_recibidos.remove(id_nodo_fallido);
}

/// Aplica replicación de datos recibiendo `ReplicaSet`.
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
