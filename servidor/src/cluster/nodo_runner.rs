use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use crate::cluster::nodo_server::iniciar_tcp_server;
use crate::server_logger::Event;
use common::element::Element;
use rand::Rng;
use rand::seq::SliceRandom;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const INTERVALO_GOSSIP_MS: u64 = 50;
const TIMEOUT_PFAIL_MS: u64 = 3000;

pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, bus: Arc<ClusterBus>) {
    let registry = match nodo.lock() {
        Ok(n) => Arc::clone(&n.pubsub_registry),
        Err(e) => {
            let msg = format!("[run_nodo] Error al obtener lock de pubsub_registry: {}", e);
            let _ = nodo.lock().map(|n| n.log_error(&msg));
            return;
        }
    };

    let puerto_tcp = match nodo.lock() {
        Ok(n) => n.info.puerto_clientes,
        Err(e) => {
            let msg = format!(
                "[run_nodo] Error al obtener lock de nodo para puerto: {}",
                e
            );
            let _ = nodo.lock().map(|n| n.log_error(&msg));
            return;
        }
    };

    let nodo_clonado = Arc::clone(&nodo);
    let registry_clonado = Arc::clone(&registry);
    let bus_clonado = Arc::clone(&bus);

    reconectar_nodos_backup(&nodo, &bus);
    mantener_conexiones_activas(Arc::clone(&nodo), Arc::clone(&bus));

    thread::spawn(move || {
        iniciar_tcp_server(nodo_clonado, puerto_tcp, registry_clonado, bus_clonado);
    });

    let mensajes: Arc<Mutex<Vec<Mensaje>>> = Arc::new(Mutex::new(Vec::new()));
    let mensajes_clone = Arc::clone(&mensajes);

    bus.iniciar_escucha(Arc::new(move |msg| {
        if let Ok(mut queue) = mensajes_clone.lock() {
            queue.push(msg);
        }
    }));

    let mut ultimo_gossip = Instant::now();

    loop {
        procesar_mensajes(&nodo, &mensajes, &bus);
        verificar_fallos(&nodo, &bus);
        detectar_y_reportar_pfail(&nodo, &bus);
        ejecutar_gossip(&nodo, &bus, &mut ultimo_gossip);
        thread::sleep(Duration::from_millis(50));
    }
}

fn reconectar_nodos_backup(nodo: &Arc<Mutex<Nodo>>, bus: &Arc<ClusterBus>) {
    if let Ok(nodo_guard) = nodo.lock() {
        for (id_otro, info) in nodo_guard.tabla_nodos.iter() {
            if id_otro != &nodo_guard.info.id {
                let addr = direccion_para_conexion(id_otro, info.ip, info.puerto_cluster);
                if bus.conectar_a(id_otro, &addr).is_ok() {
                    nodo_guard.log_important(&format!(
                        "[{}] Reconectado con nodo {} ({})",
                        nodo_guard.info.id, id_otro, addr
                    ));
                }
            }
        }
    }
}

fn mantener_conexiones_activas(nodo: Arc<Mutex<Nodo>>, bus: Arc<ClusterBus>) {
    thread::spawn(move || {
        let inicio = Instant::now();
        let duracion_max = Duration::from_secs(60);

        while inicio.elapsed() < duracion_max {
            thread::sleep(Duration::from_secs(5));

            if let Ok(nodo_guard) = nodo.lock() {
                for (id_otro, info) in nodo_guard.tabla_nodos.iter() {
                    if id_otro == &nodo_guard.info.id {
                        continue;
                    }

                    if info.estado == Estado::Fail {
                        continue;
                    }

                    if !bus.esta_conectado(id_otro) {
                        let addr = direccion_para_conexion(id_otro, info.ip, info.puerto_cluster);
                        if let Err(e) = bus.conectar_a(id_otro, &addr) {
                            nodo_guard.log_error(&format!(
                                "[{}] Reintento de conexión con {} fallido: {}",
                                nodo_guard.info.id, id_otro, e
                            ));
                        } else {
                            nodo_guard.log_important(&format!(
                                "[{}] Reconexión exitosa con {} ({})",
                                nodo_guard.info.id, id_otro, addr
                            ));
                        }
                    }
                }
            }
        }

        if let Ok(nodo_guard) = nodo.lock() {
            nodo_guard.log_info(&format!(
                "[{}] Finalizó hilo de reconexión automática.",
                nodo_guard.info.id
            ));
        }
    });
}

fn detectar_y_reportar_pfail(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus) {
    let ahora = Instant::now();
    let (id_propio, soy_master, mi_master_id, mi_master_es_fail, tiempo_inicio) = match nodo.lock()
    {
        Ok(n) => {
            let id = n.info.id.clone();
            let master = n.info.es_master;
            let master_id = n.info.master_id.clone();
            let master_fail = master_id
                .as_ref()
                .and_then(|id| n.tabla_nodos.get(id))
                .map(|m| m.estado == Estado::Fail)
                .unwrap_or(false);
            let tiempo_inicio = n.tiempo_inicio;
            (id, master, master_id, master_fail, tiempo_inicio)
        }
        Err(e) => {
            if let Ok(nodo_log) = nodo.lock() {
                nodo_log.log_error(&format!(
                    "Error al obtener lock en detectar_y_reportar_pfail (lectura): {}",
                    e
                ));
            }
            return;
        }
    };

    if ahora.duration_since(tiempo_inicio) < Duration::from_secs(15) {
        return;
    }

    let mut nuevos_pfail = vec![];

    // Paso 1: detectar nuevos PFAIL y marcarlos
    if let Ok(mut n) = nodo.lock() {
        let id_propio_log = n.info.id.clone();
        let logger = n.get_logger();

        for (id, info) in n.tabla_nodos.iter_mut() {
            let puedo_marcar = if soy_master {
                info.es_master && id != &id_propio
            } else {
                Some(id) == mi_master_id.as_ref() && mi_master_es_fail
            };

            if puedo_marcar
                && info.estado == Estado::Active
                && ahora.duration_since(info.ultimo_ping).as_millis() > TIMEOUT_PFAIL_MS as u128
                && !info.envio_fail
            {
                info.estado = Estado::Pfail;
                nuevos_pfail.push(id.clone());

                let _ = logger.send(Event::Important(format!(
                    "[{}] Nodo {} marcado como PFAIL (último ping hace > {}ms)",
                    id_propio_log, id, TIMEOUT_PFAIL_MS
                )));
            }
        }
    }

    // Paso 2: registrar el voto local
    if let Ok(mut n) = nodo.lock() {
        for id in &nuevos_pfail {
            let entry = n.votos_recibidos.entry(id.clone()).or_default();
            entry.insert(id_propio.clone());
            n.pfail_reportados.insert(id.clone());
        }
    }

    // Paso 3: enviar votos a otros nodos
    if let Ok(mut n) = nodo.lock() {
        for id in n.pfail_reportados.clone() {
            votar_fail(&mut n, &id, &id_propio, bus);
        }
        n.pfail_reportados.clear();
    }

    // Paso 4: broadcast de VOTE_FAIL
    if (soy_master || mi_master_es_fail) && !nuevos_pfail.is_empty() {
        if let Ok(n) = nodo.lock() {
            let tabla_origen = n.tabla_nodos.clone();
            for id in nuevos_pfail {
                bus.broadcast(
                    &id_propio,
                    &tabla_origen,
                    &Mensaje::VoteFail {
                        voter_id: id_propio.clone(),
                        target_id: id.clone(),
                    },
                );
                n.log_important(&format!(
                    "[{}] Broadcast de VOTE_FAIL sobre {}",
                    id_propio, id
                ));
            }
        }
    }
}

pub fn procesar_mensajes(
    nodo: &Arc<Mutex<Nodo>>,
    mensajes: &Arc<Mutex<Vec<Mensaje>>>,
    bus: &Arc<ClusterBus>,
) {
    let mut queue = match mensajes.lock() {
        Ok(q) => q,
        Err(_) => return,
    };

    while let Some(msg) = queue.pop() {
        match msg {
            Mensaje::Meet(info) => manejar_meet(nodo, info, bus),

            Mensaje::Ping { from, known_nodes } => manejar_ping(nodo, from, known_nodes, bus),

            Mensaje::Pong { from } => manejar_pong(nodo, from, bus),

            Mensaje::FailoverPromote { from, reemplaza_a } => {
                manejar_promocion(nodo, from, reemplaza_a)
            }

            Mensaje::VoteFail {
                voter_id,
                target_id,
            } => {
                if let Ok(n) = nodo.lock() {
                    let _ = n.get_logger().send(Event::Information(format!(
                        "[{}] Recibí VOTE_FAIL de {} sobre {}",
                        n.info.id, voter_id, target_id
                    )));
                }
                registrar_voto(nodo, &voter_id, &target_id, bus);
            }

            Mensaje::ReplicaSet { clave, valor } => aplicar_replicacion(nodo, clave, valor),

            Mensaje::AssignSlots(slots) => {
                if let Ok(mut n) = nodo.lock() {
                    n.set_slots(slots.clone());

                    let _ = n.get_logger().send(Event::Information(format!(
                        "[{}] Recibí AssignSlots con {} slots (ej: {:?})",
                        n.info.id,
                        slots.len(),
                        &slots[..std::cmp::min(5, slots.len())]
                    )));
                }
            }

            Mensaje::AssignReplica {
                replica_id,
                master_id,
            } => {
                if let Ok(mut n) = nodo.lock() {
                    let logger = n.get_logger();

                    if n.info.id == replica_id {
                        n.info.master_id = Some(master_id.clone());
                        let _ = logger.send(Event::Important(format!(
                            "[{}] Ahora replica de {}",
                            n.info.id, master_id
                        )));
                    }

                    if n.info.id == master_id {
                        let tiene_replica = n.tabla_nodos.contains_key(&replica_id);
                        let _ = logger.send(Event::Important(format!(
                            "[{}] Master {} recibió AssignReplica: ¿tiene info del nodo {}? {}",
                            n.info.id, master_id, replica_id, tiene_replica
                        )));

                        if let Some(replica_info) = n.tabla_nodos.get(&replica_id).cloned() {
                            let _ = logger.send(Event::Important(format!(
                                "[{}]  Agregando réplica {} (current total: {})",
                                n.info.id,
                                replica_id,
                                n.replicas.len() + 1
                            )));
                            n.replicas.push(replica_info);
                        } else {
                            let _ = logger.send(Event::ErrorEvent(format!(
                                "[{}] ️ No se encontró info del nodo {} en tabla_nodos al asignar réplica",
                                n.info.id, replica_id
                            )));
                        }
                    }
                }
            }

            Mensaje::Fail { id_nodo_fallido } => {
                manejar_mensaje_fail(nodo, &id_nodo_fallido);
            }

            Mensaje::FailoverAuthRequest {
                from_id,
                master_id,
                epoch,
                config_epoch,
                repl_offset,
            } => {
                manejar_failover_auth_request(
                    nodo,
                    from_id,
                    master_id,
                    epoch,
                    config_epoch,
                    repl_offset,
                    bus,
                );
            }

            Mensaje::FailoverAuthAck { from_id, epoch } => {
                if let Ok(mut n) = nodo.lock() {
                    if n.election_in_progress == Some(epoch) {
                        n.received_auth_acks.insert(from_id.clone());
                        n.log_important(&format!(
                            "[{}] Recibí ACK de {} para epoch {} (total: {})",
                            n.info.id,
                            from_id,
                            epoch,
                            n.received_auth_acks.len()
                        ));
                    }
                }
            }
            Mensaje::PubSubForward { channel, message } => {
                if let Ok(n) = nodo.lock() {
                    let enviados = n.pubsub_registry.dispatch(&channel, &message);
                    n.log_important(&format!(
                        "[{}] PubSubForward recibido: '{}' → {} suscriptores locales",
                        n.info.id, channel, enviados
                    ));
                }
            }
            Mensaje::ElectionStarted {
                epoch,
                candidate_id,
            } => {
                if let Ok(mut n) = nodo.lock() {
                    let cancelar = match n.election_in_progress {
                        None => true,
                        Some(local_epoch) if epoch > local_epoch => true,
                        Some(local_epoch) if epoch == local_epoch && candidate_id < n.info.id => {
                            true
                        }
                        _ => false,
                    };

                    if cancelar {
                        n.log_important(&format!(
                            "[{}] Cancelando elección local. ElectionStarted recibido: epoch={}, candidato={}",
                            n.info.id, epoch, candidate_id
                        ));
                        n.election_in_progress = Some(epoch); // Registramos el nuevo epoch
                    } else {
                        n.log_info(&format!(
                            "[{}] Ignorando ElectionStarted de {} con epoch {} (actual: {:?})",
                            n.info.id, candidate_id, epoch, n.election_in_progress
                        ));
                    }
                }
            }
        }
    }
}
fn manejar_meet(nodo: &Arc<Mutex<Nodo>>, info: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        if !n.tabla_nodos.contains_key(&info.id) {
            let _ = n.get_logger().send(Event::Information(format!(
                "[{}] Recibí MEET de {}",
                n.info.id, info.id
            )));

            n.tabla_nodos.insert(info.id.clone(), info.clone());

            let direccion = direccion_para_conexion(&info.id, info.ip, info.puerto_cluster);
            if let Err(e) = bus.conectar_a(&info.id, &direccion) {
                let _ = n.get_logger().send(Event::ErrorEvent(format!(
                    "[{}] Error al conectar con {}: {}",
                    n.info.id, info.id, e
                )));
            }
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
        let logger = n.get_logger();

        let mut actualizado = from.clone();
        actualizado.ultimo_ping = Instant::now();
        actualizado.estado = match n.tabla_nodos.get(&from.id) {
            Some(info) if info.estado == Estado::Fail => Estado::Fail,
            _ => Estado::Active,
        };

        n.tabla_nodos.insert(actualizado.id.clone(), actualizado);

        if puede_conectar_o_enviar(&from.id, &n.tabla_nodos) {
            let direccion = direccion_para_conexion(&from.id, from.ip, from.puerto_cluster);
            if let Err(e) = bus.conectar_a(&from.id, &direccion) {
                let _ = logger.send(Event::ErrorEvent(format!(
                    "[{}] Error al conectar a {} desde PING: {}",
                    n.info.id, from.id, e
                )));
            }
        }

        for otro in known_nodes {
            if otro.id != n.info.id && puede_conectar_o_enviar(&otro.id, &n.tabla_nodos) {
                let entry = n
                    .tabla_nodos
                    .entry(otro.id.clone())
                    .or_insert_with(|| otro.clone());

                entry.slots = otro.slots.clone();
                entry.estado = otro.estado.clone();
                entry.es_master = otro.es_master;
                entry.master_id = otro.master_id.clone();

                let direccion = direccion_para_conexion(&otro.id, otro.ip, otro.puerto_cluster);
                if let Err(e) = bus.conectar_a(&otro.id, &direccion) {
                    let _ = logger.send(Event::ErrorEvent(format!(
                        "[{}] No se pudo conectar a {} por gossip: {}",
                        n.info.id, otro.id, e
                    )));
                }
            }
        }

        if puede_conectar_o_enviar(&from.id, &n.tabla_nodos) {
            if let Err(error) = bus.enviar_a(
                &from.id,
                &Mensaje::Pong {
                    from: n.info.clone(),
                },
            ) {
                let _ = logger.send(Event::ErrorEvent(format!(
                    "[{}] Error al enviar PONG a {}: {}",
                    n.info.id, from.id, error
                )));
            }
        }
    }
}

fn manejar_pong(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        let logger = n.get_logger();

        let mut actualizado = from.clone();
        actualizado.ultimo_ping = Instant::now();
        actualizado.estado = match n.tabla_nodos.get(&from.id) {
            Some(info) if info.estado == Estado::Fail => Estado::Fail,
            _ => Estado::Active,
        };

        n.tabla_nodos.insert(from.id.clone(), actualizado.clone());

        if actualizado.estado != Estado::Fail {
            let direccion = direccion_para_conexion(
                &actualizado.id,
                actualizado.ip,
                actualizado.puerto_cluster,
            );
            if let Err(e) = bus.conectar_a(&actualizado.id, &direccion) {
                let _ = logger.send(Event::ErrorEvent(format!(
                    "[{}] Error al conectar a {} desde PONG: {}",
                    n.info.id, actualizado.id, e
                )));
            }
        }

        let my_id = n.info.id.clone();
        for (id, info) in n.tabla_nodos.iter() {
            if id != &my_id && info.estado != Estado::Fail {
                let direccion = direccion_para_conexion(id, info.ip, info.puerto_cluster);
                if let Err(e) = bus.conectar_a(id, &direccion) {
                    let _ = logger.send(Event::ErrorEvent(format!(
                        "[{}] No se pudo conectar a {} desde PONG: {}",
                        my_id, id, e
                    )));
                }
            }
        }
    }
}

pub fn manejar_promocion(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, reemplaza_a: String) {
    let mut n = match nodo.lock() {
        Ok(guard) => guard,
        Err(_) => return,
    };

    let my_id = n.info.id.clone();

    n.log_important(&format!(
        "[{}] PROMOTE recibido: {} ahora es MASTER (reemplaza a {})",
        my_id, from.id, reemplaza_a
    ));

    let entry = n.tabla_nodos.entry(from.id.clone()).or_insert(from.clone());
    entry.es_master = true;
    entry.estado = Estado::Active;
    entry.master_id = None;

    if n.info.master_id.as_deref() == Some(&reemplaza_a) && n.info.id != from.id {
        n.log_important(&format!(
            "[{}] Cambio mi master de {} a {}",
            my_id, reemplaza_a, from.id
        ));
        n.info.master_id = Some(from.id.clone());
    }

    let reassigned_replicas: Vec<String> = n
        .tabla_nodos
        .iter()
        .filter(|(_, info)| info.master_id.as_deref() == Some(&reemplaza_a) && info.id != from.id)
        .map(|(_, info)| info.id.clone())
        .collect();

    for replica_id in &reassigned_replicas {
        n.log_important(&format!(
            "[{}] Reasigno réplica {} al nuevo master {}",
            my_id, replica_id, from.id
        ));
    }

    for (_id, info) in n.tabla_nodos.iter_mut() {
        if reassigned_replicas.contains(&info.id) {
            info.master_id = Some(from.id.clone());
        }
    }

    if n.info.id == from.id {
        n.replicas.clear();
        n.info.es_master = true;
        n.info.master_id = None;
    }
}

fn chequear_quorum_y_marcar_fail(nodo: &mut Nodo, target: &str, bus: &ClusterBus) {
    let quorum = nodo
        .tabla_nodos
        .values()
        .filter(|n| n.es_master && n.estado == Estado::Active)
        .count()
        / 2
        + 1;

    if let (Some(votantes), Some(info)) = (
        nodo.votos_recibidos.get(target),
        nodo.tabla_nodos.get_mut(target),
    ) {
        if info.estado != Estado::Fail && !info.envio_fail && votantes.len() >= quorum {
            info.estado = Estado::Fail;
            info.envio_fail = true;

            nodo.log_important(&format!(
                "[{}] Nodo {} marcado como FAIL por quorum alcanzado (votos: {})",
                nodo.info.id,
                target,
                votantes.len()
            ));

            let tabla_origen = nodo.tabla_nodos.clone();
            bus.broadcast(
                &nodo.info.id,
                &tabla_origen,
                &Mensaje::Fail {
                    id_nodo_fallido: target.to_string(),
                },
            );

            nodo.votos_recibidos.remove(target);
        }
    }
}

pub fn verificar_fallos(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus) {
    let mut n = match nodo.lock() {
        Ok(n) => n,
        Err(_) => return,
    };

    let claves_votadas: Vec<String> = n.votos_recibidos.keys().cloned().collect();

    for id_fallido in claves_votadas {
        if let Some(info) = n.tabla_nodos.get(&id_fallido) {
            if info.estado == Estado::Fail && info.envio_fail {
                n.votos_recibidos.remove(&id_fallido);
                continue;
            }
        }

        if let Some(votantes) = n.votos_recibidos.get(&id_fallido) {
            let estado = n
                .tabla_nodos
                .get(&id_fallido)
                .map(|info| format!("{:?}", info.estado))
                .unwrap_or_else(|| "Desconocido".to_string());

            n.log_important(&format!(
                "[{}] VERIFICAR FALLOS sobre {} (estado: {}), votos: {:?}",
                n.info.id, id_fallido, estado, votantes
            ));
        }

        chequear_quorum_y_marcar_fail(&mut n, &id_fallido, bus);
    }
}

fn ejecutar_gossip(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus, ultimo_gossip: &mut Instant) {
    if ultimo_gossip.elapsed() < Duration::from_millis(INTERVALO_GOSSIP_MS) {
        return;
    }
    *ultimo_gossip = Instant::now();
    let ahora = Instant::now();
    let (conocidos, self_info, tiempo_inicio) = match nodo.lock() {
        Ok(n) => {
            let conocidos = n
                .tabla_nodos
                .values()
                .filter(|info| info.id != n.info.id && info.estado != Estado::Fail)
                .cloned()
                .collect::<Vec<_>>();
            let tiempo_inicio = n.tiempo_inicio;
            (conocidos, n.info.clone(), tiempo_inicio)
        }
        Err(_) => return,
    };

    if ahora.duration_since(tiempo_inicio) < Duration::from_secs(12) {
        return;
    }

    if conocidos.is_empty() {
        return;
    }

    let mut rng = rand::thread_rng();
    if let Some(destino) = conocidos.choose(&mut rng) {
        if let Ok(n) = nodo.lock() {
            let mut known_subset = n
                .tabla_nodos
                .values()
                .filter(|info| {
                    info.id != n.info.id && info.id != destino.id && info.estado != Estado::Fail
                })
                .take(3)
                .cloned()
                .collect::<Vec<_>>();

            known_subset.push(self_info.clone());

            if let Err(error) = bus.enviar_a(
                &destino.id,
                &Mensaje::Ping {
                    from: self_info.clone(),
                    known_nodes: known_subset,
                },
            ) {
                n.log_error(&format!(
                    "[{}] Error al comunicar al destino {} durante gossip: {}",
                    n.info.id, destino.id, error
                ));
            }
        }
    }
}

pub fn registrar_voto(nodo: &Arc<Mutex<Nodo>>, voter: &str, target: &str, bus: &Arc<ClusterBus>) {
    let from_id = {
        let n = match nodo.lock() {
            Ok(n) => n,
            Err(_) => return,
        };
        n.info.id.clone()
    };

    let mut n = match nodo.lock() {
        Ok(n) => n,
        Err(_) => return,
    };

    let entry = n.votos_recibidos.entry(target.to_string()).or_default();
    let nuevo_voto = entry.insert(voter.to_string());

    if nuevo_voto {
        n.log_important(&format!(
            "[{}] Registré voto de {} sobre {}",
            from_id, voter, target
        ));
    }

    chequear_quorum_y_marcar_fail(&mut n, target, bus);

    if n.info.es_master {
        return;
    }

    let soy_replica_de_fallido = match &n.info.master_id {
        Some(master_id) => master_id == target,
        None => false,
    };

    if !soy_replica_de_fallido {
        return;
    }

    if let Some(master_info) = n.tabla_nodos.get(target) {
        if master_info.estado != Estado::Fail {
            return;
        }
    }

    if n.election_in_progress.is_some() {
        n.log_info(&format!(
            "[{}] Ya hay una elección en progreso, no intento otra",
            n.info.id
        ));
        return;
    }

    // Candidatas a promoción
    let my_id = n.info.id.clone();
    let my_offset = n.info.repl_offset;

    let candidatas = n
        .tabla_nodos
        .values()
        .filter(|info| info.master_id.as_deref() == Some(target) && info.estado == Estado::Active)
        .map(|info| (info.repl_offset, info.id.clone()))
        .chain(std::iter::once((my_offset, my_id.clone())))
        .collect::<Vec<_>>();

    n.log_important(&format!("[{}] Candidatas a promoción:", n.info.id));
    for (offset, id) in &candidatas {
        n.log_important(&format!("    - {} con offset {}", id, offset));
    }

    let (_mayor_offset, _ganador_id) = match candidatas.iter().max_by(|a, b| {
        let cmp_offset = a.0.cmp(&b.0);
        if cmp_offset == std::cmp::Ordering::Equal {
            b.1.cmp(&a.1)
        } else {
            cmp_offset
        }
    }) {
        Some((o, id)) => (*o, id.clone()),
        None => return,
    };

    // Marcar que se inicia una elección
    n.current_epoch += 1;
    n.election_in_progress = Some(n.current_epoch);
    n.received_auth_acks.clear();

    let epoch = n.current_epoch;
    n.log_important(&format!(
        "[{}] Inicio proceso de promoción para epoch {} con offset {}",
        n.info.id, epoch, my_offset
    ));

    // 🔄 Broadcast ElectionStarted
    let election_msg = Mensaje::ElectionStarted {
        epoch,
        candidate_id: n.info.id.clone(),
    };
    bus.broadcast(&n.info.id, &n.tabla_nodos, &election_msg);

    drop(n); // liberamos el lock antes del thread

    let nodo_clonado = Arc::clone(nodo);
    let bus_clonado = Arc::clone(bus);
    thread::spawn(move || {
        thread::sleep(calcular_delay_rank(&nodo_clonado));
        intentar_promocion(&nodo_clonado, bus_clonado, epoch);
    });
}

pub fn votar_fail(nodo: &mut Nodo, id_fallido: &str, votante: &str, bus: &ClusterBus) {
    if let Some(info) = nodo.tabla_nodos.get(id_fallido) {
        if info.estado == Estado::Fail || info.envio_fail {
            return;
        }
    }

    let soy_master_activo = nodo.info.es_master && nodo.info.estado == Estado::Active;
    if !soy_master_activo {
        return;
    }

    nodo.log_info(&format!(
        "[{}] Enviando VOTE_FAIL por {} (votante: {})",
        nodo.info.id, id_fallido, votante
    ));

    let tabla_origen = nodo.tabla_nodos.clone();
    bus.broadcast(
        &nodo.info.id,
        &tabla_origen,
        &Mensaje::VoteFail {
            voter_id: votante.to_string(),
            target_id: id_fallido.to_string(),
        },
    );
}

pub fn manejar_mensaje_fail(nodo: &Arc<Mutex<Nodo>>, id_nodo_fallido: &str) {
    if let Ok(mut n) = nodo.lock() {
        n.log_important(&format!(
            "[{}] Nodo {} marcado como FAIL (REPLICA)",
            n.info.id, id_nodo_fallido
        ));

        if let Some(info) = n.tabla_nodos.get_mut(id_nodo_fallido) {
            if info.estado != Estado::Fail {
                info.estado = Estado::Fail;
                info.envio_fail = true;
            }
        }
        n.votos_recibidos.remove(id_nodo_fallido);
    }
}

fn aplicar_replicacion(nodo: &Arc<Mutex<Nodo>>, clave: String, valor: String) {
    if let Ok(n) = nodo.lock() {
        n.log_info(&format!(
            "[{}] ReplicaSet recibido. Guardando clave '{}' con valor '{}'",
            n.info.id, clave, valor
        ));

        match n.db.write() {
            Ok(mut db) => {
                db.insert(clave.clone(), Element::RedisString(valor.clone()));
            }
            Err(_) => {
                n.log_error(&format!(
                    "[{}] No se pudo obtener el lock de escritura para clave '{}'",
                    n.info.id, clave
                ));
            }
        }
    } else {
        eprintln!("[REPLICA] No se pudo obtener el lock del nodo");
    }
}

fn puede_conectar_o_enviar(id: &str, tabla: &HashMap<String, NodoInfo>) -> bool {
    matches!(tabla.get(id), Some(info) if info.estado != Estado::Fail)
}

fn calcular_delay_rank(nodo: &Arc<Mutex<Nodo>>) -> Duration {
    let (mi_offset, master_id, logger, nodo_id, tabla) = {
        let n = nodo.lock().unwrap();
        (
            n.info.repl_offset,
            n.info.master_id.clone(),
            n.get_logger(),
            n.info.id.clone(),
            n.tabla_nodos.clone(),
        )
    };

    let mut offsets: Vec<u64> = tabla
        .values()
        .filter(|info| master_id.as_deref() == Some(&info.master_id.clone().unwrap_or_default()))
        .map(|info| info.repl_offset)
        .collect();

    offsets.push(mi_offset);
    offsets.sort_unstable_by(|a, b| b.cmp(a));

    let rank = offsets.iter().position(|&x| x == mi_offset).unwrap_or(0);

    let base = 500;
    let rand_delay = rand::thread_rng().gen_range(0..500);
    let total_delay = base + rand_delay + (rank as u64 * 1000);

    let _ = logger.send(Event::Important(format!(
        "[{}] calcular_delay_rank → offset={}, offsets={:?}, rank={}, delay={}ms",
        nodo_id, mi_offset, offsets, rank, total_delay
    )));

    Duration::from_millis(total_delay)
}

pub fn intentar_promocion(nodo: &Arc<Mutex<Nodo>>, bus: Arc<ClusterBus>, epoch: u64) {
    let result = {
        if let Ok(n) = nodo.lock() {
            if n.election_in_progress != Some(epoch) {
                return;
            }

            let master_id = n.info.master_id.clone().unwrap_or_default();
            let config_epoch = n
                .tabla_nodos
                .get(&master_id)
                .map(|m| m.config_epoch)
                .unwrap_or(0);
            let mi_id = n.info.id.clone();
            let offset = n.info.repl_offset;
            let tabla = n.tabla_nodos.clone();
            let logger = n.get_logger();

            Some((master_id, config_epoch, mi_id, offset, tabla, logger))
        } else {
            return;
        }
    };

    let (master_id, config_epoch, mi_id, offset, tabla, logger) = match result {
        Some(t) => t,
        None => return,
    };

    for (id, info) in &tabla {
        if info.es_master && info.estado == Estado::Active {
            let _ = logger.send(Event::Information(format!(
                "[{}] Enviando FailoverAuthRequest a {} para epoch {}",
                mi_id, id, epoch
            )));

            let _ = bus.enviar_a(
                id,
                &Mensaje::FailoverAuthRequest {
                    from_id: mi_id.clone(),
                    master_id: master_id.clone(),
                    epoch,
                    config_epoch,
                    repl_offset: offset,
                },
            );
        }
    }

    let nodo_clonado = Arc::clone(nodo);
    let bus_clonado = Arc::clone(&bus);

    thread::spawn(move || {
        thread::sleep(Duration::from_secs(3));

        let mut n = match nodo_clonado.lock() {
            Ok(n) => n,
            Err(_) => return,
        };

        let quorum = n
            .tabla_nodos
            .values()
            .filter(|i| i.es_master && i.estado == Estado::Active)
            .count()
            / 2
            + 1;

        if n.election_in_progress != Some(epoch) {
            return;
        }

        if n.received_auth_acks.len() >= quorum {
            n.log_important(&format!(
                "[{}] (PROMOCIÓN) Epoch actual: {}, Recibidos ACKs: {}",
                n.info.id,
                epoch,
                n.received_auth_acks.len()
            ));

            n.info.es_master = true;
            n.info.master_id = None;
            n.replicas.clear();
            n.info.config_epoch += 1;
            n.election_in_progress = None;

            let tabla = n.tabla_nodos.clone();
            bus_clonado.broadcast(
                &n.info.id,
                &tabla,
                &Mensaje::FailoverPromote {
                    from: n.info.clone(),
                    reemplaza_a: master_id,
                },
            );
        } else {
            n.log_important(&format!(
                "[{}] Falló la elección, ACKs: {} (necesarios: {}). Se activará fallback.",
                n.info.id,
                n.received_auth_acks.len(),
                quorum
            ));

            let id_self = n.info.id.clone();
            let replicables = n
                .tabla_nodos
                .values()
                .filter(|info| {
                    info.master_id.as_deref() == Some(&master_id) && info.estado == Estado::Active
                })
                .map(|info| info.id.clone())
                .chain(std::iter::once(id_self.clone()))
                .collect::<Vec<String>>();

            let min_id = replicables.into_iter().min().unwrap_or(id_self.clone());

            if id_self == min_id {
                // Soy la réplica activa con ID más bajo → ME PROMUEVO FORZADAMENTE
                n.log_important(&format!(
                    "[{}] Soy la réplica activa con ID más bajo → me promuevo forzadamente.",
                    n.info.id
                ));

                n.info.es_master = true;
                n.info.master_id = None;
                n.replicas.clear();
                n.info.config_epoch += 1;
                n.election_in_progress = None;

                let tabla = n.tabla_nodos.clone();
                drop(n);

                bus_clonado.broadcast(
                    &id_self,
                    &tabla,
                    &Mensaje::FailoverPromote {
                        from: nodo_clonado.lock().unwrap().info.clone(),
                        reemplaza_a: master_id,
                    },
                );
            } else {
                n.log_important(&format!(
                    "[{}] No soy la réplica con menor ID. Espero promoción externa.",
                    n.info.id
                ));
                n.election_in_progress = None;
            }
        }
    });
}

fn manejar_failover_auth_request(
    nodo: &Arc<Mutex<Nodo>>,
    from_id: String,
    master_id: String,
    epoch: u64,
    config_epoch: u64,
    repl_offset: u64,
    bus: &ClusterBus,
) {
    if let Ok(mut n) = nodo.lock() {
        let master_info = n.tabla_nodos.get(&master_id);
        let puede_votar = epoch > n.last_vote_epoch
            && master_info
                .map(|m| m.estado == Estado::Fail)
                .unwrap_or(false)
            && master_info
                .map(|m| config_epoch >= m.config_epoch)
                .unwrap_or(true);

        let offset_aceptable = {
            let offsets: Vec<_> = n
                .tabla_nodos
                .values()
                .filter(|i| i.master_id.as_deref() == Some(&master_id))
                .map(|i| i.repl_offset)
                .collect();
            offsets
                .iter()
                .all(|&o| repl_offset >= o.saturating_sub(1000))
        };

        if puede_votar && offset_aceptable {
            n.last_vote_epoch = epoch;
            let _ = bus.enviar_a(
                &from_id,
                &Mensaje::FailoverAuthAck {
                    from_id: n.info.id.clone(),
                    epoch,
                },
            );
            n.log_important(&format!(
                "[{}] Quiero votar por {} con epoch={}, last_vote_epoch={}, offset={}",
                n.info.id, from_id, epoch, n.last_vote_epoch, repl_offset
            ));
        } else {
            n.log_info(&format!(
                "[{}] Rechacé voto por {} en epoch {} (puede_votar={}, offset_aceptable={})",
                n.info.id, from_id, epoch, puede_votar, offset_aceptable
            ));
        }
    }
}

fn direccion_para_conexion(id: &str, ip: std::net::IpAddr, puerto: u16) -> String {
    if std::env::var("EN_DOCKER").unwrap_or_default() == "1" {
        format!("{}:{}", id, puerto) // nombre del servicio Docker + puerto
    } else {
        format!("{}:{}", ip, puerto) // IP real (127.0.0.1) + puerto
    }
}
