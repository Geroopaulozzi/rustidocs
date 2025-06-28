use std::collections::HashMap;
use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use crate::cluster::nodo_server::iniciar_tcp_server;
use common::element::Element;
use rand::seq::SliceRandom;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const INTERVALO_GOSSIP_MS: u64 = 50;
const TIMEOUT_PFAIL_MS: u64 = 3000;


pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, bus: Arc<ClusterBus>) {
    let registry = {
        let n = nodo.lock().unwrap();
        Arc::clone(&n.pubsub_registry)
    };

    let puerto_tcp = nodo.lock().unwrap().info.puerto_clientes;
    let nodo_clonado = Arc::clone(&nodo);
    let registry_clonado = Arc::clone(&registry);
    let bus_clonado = Arc::clone(&bus);

    thread::spawn(move || {
        iniciar_tcp_server(nodo_clonado, puerto_tcp, registry_clonado, bus_clonado);
    });

    let mensajes: Arc<Mutex<Vec<Mensaje>>> = Arc::new(Mutex::new(Vec::new()));
    let mensajes_clone = Arc::clone(&mensajes);

    bus.iniciar_escucha(Arc::new(move |msg| {
        let mut queue = mensajes_clone.lock().unwrap();
        queue.push(msg);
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


fn detectar_y_reportar_pfail(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus) {
    let ahora = Instant::now();
    let id_propio;
    let soy_master;
    let mi_master_id;
    let mi_master_es_fail;
    let mut nuevos_pfail = vec![];

    {
        let n = nodo.lock().unwrap();
        id_propio = n.info.id.clone();
        soy_master = n.info.es_master;
        mi_master_id = n.info.master_id.clone();
        mi_master_es_fail = mi_master_id.as_ref()
            .and_then(|id| n.tabla_nodos.get(id))
            .map(|m| m.estado == Estado::Fail)
            .unwrap_or(false);
    }

    // Paso 1: detectar nuevos PFAIL y marcarlos
    {
        let mut n = nodo.lock().unwrap();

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
            }
        }
    }

    // Paso 2: registrar el voto local
    {
        let mut n = nodo.lock().unwrap();
        for id in &nuevos_pfail {
            let entry = n.votos_recibidos.entry(id.clone()).or_default();
            let fue_nuevo = entry.insert(id_propio.clone());
            if fue_nuevo {
                // println!(
                //     "[{}] Registré mi propio voto local sobre {} (por PFAIL)",
                //     id_propio, id
                // );
            }
        }

        for id in &nuevos_pfail {
            if !n.pfail_reportados.contains(id) {
                n.pfail_reportados.insert(id.clone());
            }
        }
    }

    // Paso 3: enviar votos a otros nodos
    {
        let mut n = nodo.lock().unwrap();
        for id in &n.pfail_reportados.clone().into_iter().collect::<Vec<_>>() {
            votar_fail(&mut n, id, &id_propio, bus);
        }
        n.pfail_reportados.clear();
    }

    // Paso 4: broadcast de VOTE_FAIL
    let tabla_origen: HashMap<String, NodoInfo>;
    {
        let n = nodo.lock().unwrap();
        tabla_origen = n.tabla_nodos.clone(); // Clonás toda la tabla para lectura sin lock
    }
    {
        if soy_master || mi_master_es_fail {
            for id in nuevos_pfail {
                // println!(
                //     "[{}] Enviando VOTE_FAIL (broadcast) sobre {}",
                //     id_propio, id
                // );
                bus.broadcast(
                    &id_propio,
                    &tabla_origen,
                    &Mensaje::VoteFail {
                        voter_id: id_propio.clone(),
                        target_id: id.clone(),
                    },
                );
            }
        }
    }
}





fn procesar_mensajes(
    nodo: &Arc<Mutex<Nodo>>,
    mensajes: &Arc<Mutex<Vec<Mensaje>>>,
    bus: &ClusterBus,
) {
    let mut queue = mensajes.lock().unwrap();
    while let Some(msg) = queue.pop() {
        match msg {
            Mensaje::Meet(info) => manejar_meet(nodo, info, bus),
            Mensaje::Ping { from, known_nodes } => manejar_ping(nodo, from, known_nodes, bus),
            Mensaje::Pong { from } => manejar_pong(nodo, from, bus),
            Mensaje::FailoverPromote { from, reemplaza_a } => manejar_promocion(nodo, from, reemplaza_a),
            Mensaje::VoteFail {
                voter_id,
                target_id,
            } => {
                // println!(
                //     "[{}] Recibí VOTE_FAIL de {} sobre {}",
                //     nodo.lock().unwrap().info.id,
                //     voter_id,
                //     target_id
                // );
                registrar_voto(nodo, &voter_id, &target_id, bus);
            },  
            Mensaje::ReplicaSet { clave, valor } => aplicar_replicacion(nodo, clave, valor),
            Mensaje::AssignSlots(slots) => {
                {
                    let mut n = nodo.lock().unwrap();            
                    n.set_slots(slots.clone());
            
                }
            
                // Lock nuevo para el println
                // let n = nodo.lock().unwrap();
                // println!(
                //     "[{}] Recibí AssignSlots con {} slots (ej: {:?})",
                //     n.info.id,
                //     slots.len(),
                //     &slots[..std::cmp::min(5, slots.len())]
                // );
            }
            
            
            Mensaje::AssignReplica {
                replica_id,
                master_id,
            } => {
                let mut n = nodo.lock().unwrap();
            
                if n.info.id == replica_id {
                    n.info.master_id = Some(master_id.clone());
                    println!("[{}] Ahora replica de {}", n.info.id, master_id);
                }
            
                if n.info.id == master_id {
                    let tiene_replica = n.tabla_nodos.contains_key(&replica_id);
                    println!(
                        "[{}] Master {} recibió AssignReplica: ¿tiene info del nodo {}? {}",
                        n.info.id, master_id, replica_id, tiene_replica
                    );
                    if let Some(replica_info) = n.tabla_nodos.get(&replica_id).cloned() {
                        println!(
                            "[{}]  Agregando réplica {} (current total: {})",
                            n.info.id,
                            replica_id,
                            n.replicas.len() + 1
                        );
                        n.replicas.push(replica_info);
                    } else {
                        println!(
                            "[{}] ️ No se encontró info del nodo {} en tabla_nodos al asignar réplica",
                            n.info.id, replica_id
                        );
                    }
                }
            }
            
            Mensaje::Fail { id_nodo_fallido } => {
                manejar_mensaje_fail(nodo, &id_nodo_fallido);
            }
        }
    }
}


fn manejar_meet(nodo: &Arc<Mutex<Nodo>>, info: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        if !n.tabla_nodos.contains_key(&info.id) {
            // println!("[{}] Recibí MEET de {}", n.info.id, info.id);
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
        let mut actualizado = from.clone();
        actualizado.ultimo_ping = Instant::now();
        actualizado.estado = match n.tabla_nodos.get(&from.id) {
            Some(info) if info.estado == Estado::Fail => Estado::Fail,
            _ => Estado::Active,
        };

        n.tabla_nodos.insert(actualizado.id.clone(), actualizado);

        if let Some(info) = n.tabla_nodos.get(&from.id) {
            if info.estado != Estado::Fail {
                let direccion = format!("{}:{}", info.ip, info.puerto_cluster);
                let _ = bus.conectar_a(&info.id, &direccion);
            }
        }

        // Procesar nodos conocidos (gossip)
        for otro in known_nodes {
            if otro.estado != Estado::Fail {
                if otro.id != n.info.id {
                    let entry = n
                        .tabla_nodos
                        .entry(otro.id.clone())
                        .or_insert_with(|| otro.clone());

                    // Actualizar información básica
                    entry.slots = otro.slots.clone();
                    entry.estado = otro.estado.clone();
                    entry.es_master = otro.es_master;
                    entry.master_id = otro.master_id.clone();

                    let direccion = format!("{}:{}", otro.ip, otro.puerto_cluster);
                    if let Err(e) = bus.conectar_a(&otro.id, &direccion) {
                        println!(
                            "[{}] No se pudo conectar a {} por gossip: {}",
                            n.info.id, otro.id, e
                        );
                    }
                }
            }
        }
        // Responder con un PONG
        if let Err(error) = bus.enviar_a(
            &from.id,
            &Mensaje::Pong {
                from: n.info.clone(),
            },
        ){
            eprintln!("error: {} al enviar al nodo: {}", error, n.info.id);
        }
    }
}



fn manejar_pong(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, bus: &ClusterBus) {
    if let Ok(mut n) = nodo.lock() {
        let mut actualizado = from.clone();
        actualizado.ultimo_ping = Instant::now();
        actualizado.estado = match n.tabla_nodos.get(&from.id) {
            Some(info) if info.estado == Estado::Fail => Estado::Fail,
            _ => Estado::Active,
        };

        n.tabla_nodos.insert(from.id.clone(), actualizado.clone());

        if actualizado.estado != Estado::Fail {
            let direccion = format!("{}:{}", actualizado.ip, actualizado.puerto_cluster);
            let _ = bus.conectar_a(&actualizado.id, &direccion);
        }

        // Además, forzar gossip de conexión con otros si vienen embebidos
        let my_id = n.info.id.clone();

        for (id, info) in n.tabla_nodos.iter() {
            if id != &my_id && info.estado != Estado::Fail {
                let direccion = format!("{}:{}", info.ip, info.puerto_cluster);
                if let Err(e) = bus.conectar_a(id, &direccion) {
                    println!(
                        "[{}] No se pudo conectar a {} desde PONG: {}",
                        my_id, id, e
                    );
                }
            }
        }

    }
}


pub fn manejar_promocion(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, reemplaza_a: String) {
    let mut n = nodo.lock().unwrap();
    let my_id = n.info.id.clone();

    println!(
        "[{}] PROMOTE recibido: {} ahora es MASTER (reemplaza a {})",
        my_id, from.id, reemplaza_a
    );

    let entry = n.tabla_nodos.entry(from.id.clone()).or_insert(from.clone());
    entry.es_master = true;
    entry.estado = Estado::Active;
    entry.master_id = None;

    // Si yo era réplica del nodo caído y no soy el nuevo master, actualizo mi master_id
    if n.info.master_id.as_deref() == Some(&reemplaza_a) && n.info.id != from.id {
        println!(
            "[{}] Cambio mi master de {} a {}",
            my_id, reemplaza_a, from.id
        );
        n.info.master_id = Some(from.id.clone());
    }

    // Reasignar otras réplicas del nodo caído al nuevo master
    for (_id, info) in n.tabla_nodos.iter_mut() {
        if info.master_id.as_deref() == Some(&reemplaza_a) && info.id != from.id {
            println!(
                "[{}] Reasigno réplica {} al nuevo master {}",
                my_id, info.id, from.id
            );
            info.master_id = Some(from.id.clone());
        }
    }

    // Si yo soy el nuevo master, actualizo mi info
    if n.info.id == from.id {
        n.replicas.clear(); // se promueve a master, pierde sus réplicas anteriores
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

        if info.estado != Estado::Fail
            && !info.envio_fail
            && votantes.len() >= quorum
        {
            info.estado = Estado::Fail;
            info.envio_fail = true;


            println!(
                "========================[{}] Nodo {} marcado como FAIL por quorum alcanzado (votos: {})=========================",
                nodo.info.id,
                target,
                votantes.len()
            );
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
    let mut nodo = nodo.lock().unwrap();

    let claves_votadas: Vec<String> = nodo.votos_recibidos.keys().cloned().collect();

    for id_fallido in claves_votadas {

        if let Some(info) = nodo.tabla_nodos.get(&id_fallido) {
            if info.estado == Estado::Fail && info.envio_fail {
                nodo.votos_recibidos.remove(&id_fallido);
                continue;
            }
        }

        if let Some(votantes) = nodo.votos_recibidos.get(&id_fallido) {
            let estado = nodo.tabla_nodos
                .get(&id_fallido)
                .map(|info| format!("{:?}", info.estado))
                .unwrap_or("Desconocido".to_string());

            println!(
                "[{}] VERIFICAR FALLOS sobre {} (estado: {}), votos: {:?}",
                nodo.info.id, id_fallido, estado, votantes
            );
        }

        chequear_quorum_y_marcar_fail(&mut nodo, &id_fallido, bus);
    }
}

fn ejecutar_gossip(nodo: &Arc<Mutex<Nodo>>, bus: &ClusterBus, ultimo_gossip: &mut Instant) {
    if ultimo_gossip.elapsed() < Duration::from_millis(INTERVALO_GOSSIP_MS) {
        return;
    }
    *ultimo_gossip = Instant::now();

    let conocidos;
    let self_info;

    {
        let n = nodo.lock().unwrap();

        conocidos = n.tabla_nodos
            .values()
            .filter(|info| info.id != n.info.id)
            .filter(|info| info.estado != Estado::Fail)
            .cloned()
            .collect::<Vec<_>>();

        self_info = n.info.clone();
    }

    if conocidos.is_empty() {
        return;
    }

    let mut rng = rand::thread_rng();
    if let Some(destino) = conocidos.choose(&mut rng) {
        if let Ok(n) = nodo.lock() {
            let known_subset = n
                .tabla_nodos
                .values()
                .filter(|info| {
                    info.id != n.info.id
                        && info.id != destino.id
                        && info.estado != Estado::Fail
                })
                .take(3)
                .cloned()
                .collect::<Vec<_>>();

            let mut known_subset = known_subset;
            known_subset.push(self_info.clone());

            if let Err(error) = bus.enviar_a(
                &destino.id,
                &Mensaje::Ping {
                    from: self_info.clone(),
                    known_nodes: known_subset,
                },
            ) {
                eprintln!("[{}] Error al comunicar al destino {}", destino.id, error);
            }
        }
    }
}



pub fn registrar_voto(nodo: &Arc<Mutex<Nodo>>, voter: &str, target: &str, bus: &ClusterBus) {
    let from_id = {
        let n = nodo.lock().unwrap();
        n.info.id.clone()
    };

    let mut n = nodo.lock().unwrap();
    let entry = n.votos_recibidos.entry(target.to_string()).or_default();
    let nuevo_voto = entry.insert(voter.to_string());

    //prints votacion
    if nuevo_voto {
        println!(
            "[{}] Registré voto de {} sobre {}",
            from_id, voter, target
        );
    }

    // println!(
    //     "[{}] Votos actuales sobre {}: {:?}",
    //     from_id, target, entry
    // );

    chequear_quorum_y_marcar_fail(&mut n, target, bus);

    // Ya soy master, no me promociono de nuevo
    if n.info.es_master {
        return;
    }

    // Solo intento promoverme si soy réplica del nodo fallido
    let soy_replica_de_fallido = match &n.info.master_id {
        Some(master_id) => master_id == target,
        None => false,
    };

    if !soy_replica_de_fallido {
        return;
    }

    // Confirmar que el nodo target está en FAIL
    if let Some(master_info) = n.tabla_nodos.get(target) {
        if master_info.estado != Estado::Fail {
            return;
        }
    }

    let my_id = n.info.id.clone();
    let my_offset = n.info.repl_offset;

    // 1. Filtrar solo las réplicas activas
    let candidatas = n
    .tabla_nodos
    .values()
    .filter(|info| {
        info.master_id.as_deref() == Some(target) && info.estado == Estado::Active
    })
    .map(|info| (info.repl_offset, info.id.clone()))
    .chain(std::iter::once((my_offset, my_id.clone())))
    .collect::<Vec<_>>();


    println!("[{}] Candidatas a promoción:", n.info.id);
    for (offset, id) in &candidatas {
        println!("    - {} con offset {}", id, offset);
    }

    // 2. Buscar el máximo offset, y dentro de esos, el menor ID
    let (mayor_offset, ganador_id) = candidatas
    .iter()
    .max_by(|a, b| {
        let cmp_offset = a.0.cmp(&b.0);
        if cmp_offset == std::cmp::Ordering::Equal {
            b.1.cmp(&a.1) // invertir: menor ID gana
        } else {
            cmp_offset
        }
    })
    .unwrap()
    .clone();


    println!(
        "[{}] Ganador desempate: {} con offset {}",
        n.info.id, ganador_id, mayor_offset
    );


    // 3. Si no soy el ganador, no me promuevo
    if n.info.id != ganador_id {
        println!(
            "[{}] No me promuevo: otro nodo activo tiene offset {} con ID menor: {}",
            n.info.id, mayor_offset, ganador_id
        );
        return;
    }

    // Me promuevo
    println!(
        "[{}] PROMOVIÉNDOME A MASTER. Offset local: {}, offset más alto: {}",
        n.info.id, my_offset, mayor_offset
    );

    n.info.es_master = true;
    n.info.master_id = None;
    n.replicas.clear();

    println!("[{}] Broadcast FAILOVER_PROMOTE", n.info.id);

    let tabla_origen = n.tabla_nodos.clone();

    bus.broadcast(
        &n.info.id,
        &tabla_origen,
        &Mensaje::FailoverPromote {
            from: n.info.clone(),
            reemplaza_a: target.to_string(),
        },
    );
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
    let mut nodo = nodo.lock().unwrap();

    println!(
        "[{}] Nodo {} marcado como FAIL (REPLICA))",
        nodo.info.id,
        id_nodo_fallido,
    );

    if let Some(info) = nodo.tabla_nodos.get_mut(id_nodo_fallido) {
        if info.estado != Estado::Fail {
            info.estado = Estado::Fail;
            info.envio_fail = true;
        }
    }
    nodo.votos_recibidos.remove(id_nodo_fallido);
}


fn aplicar_replicacion(nodo: &Arc<Mutex<Nodo>>, clave: String, valor: String) {
    if let Ok(n) = nodo.lock() {
        println!(
            "[{}] ReplicaSet recibido. Guardando clave '{}' con valor '{}'",
            n.info.id, clave, valor
        );

        if let Ok(mut db) = n.db.write() {
            db.insert(clave.clone(), Element::RedisString(valor.clone()));
        } else {
            eprintln!("[{}] No se pudo obtener el lock de escritura", n.info.id);
        }
    } else {
        eprintln!("Error al obtener el lock del nodo");
    }
}