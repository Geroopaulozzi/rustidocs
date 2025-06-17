use crate::cluster::bus::{Bus, Mensaje};
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::nodo_thread::run_nodo;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

pub fn inicializar_cluster_con_bus(
    cant_masters: usize,
) -> (Arc<Mutex<Bus>>, Vec<Arc<Mutex<Nodo>>>) {
    let bus = Arc::new(Mutex::new(Bus::new()));
    let mut nodos = Vec::new();
    let mut nodos_info = Vec::new();
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let mut port_base = 7000;
    let mut nodo_id_counter = 0;

    // 1. Crear todos los nodos
    for _ in 0..cant_masters {
        crear_master_con_replicas(
            &mut nodos,
            &mut nodos_info,
            &mut nodo_id_counter,
            &mut port_base,
            ip,
        );
    }

    // 2. Asignar slots
    asignar_slots(&nodos);

    // 3. Registrar en Bus y lanzar nodos
    for nodo_arc in &nodos {
        let nodo_guard = nodo_arc.lock().unwrap();
        let id = nodo_guard.info.id.clone();
        let (tx, rx) = mpsc::channel();
        bus.lock().unwrap().registrar_nodo(&id, tx);
        let bus_clonado = Arc::clone(&bus);
        let nodo_clonado = Arc::clone(nodo_arc);
        thread::spawn(move || run_nodo(nodo_clonado, rx, bus_clonado));
    }
    for nodo in &nodos {
    if let Ok(n) = nodo.lock() {
        for info in &mut nodos_info {
            if info.id == n.info.id {
                info.slots = n.info.slots.clone(); // Copiar los slots actualizados
            }
        }
    }
}

    // 4. Enviar mensajes MEET
    thread::sleep(Duration::from_millis(100));
    enviar_meet_inicial(&bus, &nodos_info);

    (bus, nodos)
}

fn crear_master_con_replicas(
    nodos: &mut Vec<Arc<Mutex<Nodo>>>,
    nodos_info: &mut Vec<NodoInfo>,
    nodo_id_counter: &mut usize,
    port_base: &mut u16,
    ip: IpAddr,
) {
    // Master
    let master_id = format!("nodo_{}", nodo_id_counter);
    let master_info = NodoInfo::new(&master_id, ip, *port_base, *port_base + 1000, true);
    let master = Arc::new(Mutex::new(Nodo::new(
        &master_id,
        ip,
        *port_base,
        *port_base + 1000,
        true,
    )));
    nodos.push(master.clone());
    nodos_info.push(master_info);
    *nodo_id_counter += 1;
    *port_base += 1;

    // Réplicas
    for _ in 0..2 {
        let replica_id = format!("nodo_{}", nodo_id_counter);
        let replica_info = NodoInfo::new(&replica_id, ip, *port_base, *port_base + 1000, false);
        let replica = Arc::new(Mutex::new(Nodo::new(
            &replica_id,
            ip,
            *port_base,
            *port_base + 1000,
            false,
        )));
        nodos.push(replica.clone());
        nodos_info.push(replica_info);
        *nodo_id_counter += 1;
        *port_base += 1;
    }
}

fn asignar_slots(nodos: &[Arc<Mutex<Nodo>>]) {
    let total_slots = 16384;
    let masters: Vec<_> = nodos
        .iter()
        .filter_map(|n| {
            if let Ok(guard) = n.lock() {
                if guard.info.es_master {
                    Some(n.clone())
                } else {
                    None
                }
            } else {
                eprintln!("Error: no se pudo lockear un nodo al asignar slots");
                None
            }
        })
        .filter_map(|n| {
            if let Ok(guard) = n.lock() {
                if guard.info.es_master {
                    Some(n.clone())
                } else {
                    None
                }
            } else {
                eprintln!("Error: no se pudo lockear un nodo al asignar slots");
                None
            }
        })
        .collect();

    if masters.is_empty() {
        eprintln!("Error: no hay masters disponibles para asignar slots");
        return;
    }

    if masters.is_empty() {
        eprintln!("Error: no hay masters disponibles para asignar slots");
        return;
    }

    let slots_por_nodo = total_slots / masters.len();

    for (i, nodo_arc) in masters.iter().enumerate() {
        let start = i * slots_por_nodo;
        let end = if i == masters.len() - 1 {
            total_slots
        } else {
            (i + 1) * slots_por_nodo
        };

        if let Ok(mut nodo) = nodo_arc.lock() {
            nodo.info.slots = (start as u16..end as u16).collect();
            println!(
            "===================[{}] Slots asignados: {}-{} ({} slots)=========================",
            nodo.info.id,
            nodo.info.slots.first().unwrap_or(&0),
            nodo.info.slots.last().unwrap_or(&0),
            nodo.info.slots.len()
        );

        } else {
            eprintln!("Error: no se pudo lockear el master al asignar slots");
        }
    }
    
}

fn enviar_meet_inicial(bus: &Arc<Mutex<Bus>>, nodos_info: &[NodoInfo]) {
    if let Ok(bus_guard) = bus.lock() {
        for (id, tx) in &bus_guard.txs {
            for info in nodos_info {
                if &info.id != id {
                    if let Err(e) = tx.send(Mensaje::Meet(info.clone())) {
                        eprintln!("Error enviando Meet a {}: {}", id, e);
                    }
                }
fn enviar_meet_inicial(bus: &Arc<Mutex<Bus>>, nodos_info: &[NodoInfo]) {
    if let Ok(bus_guard) = bus.lock() {
        for (id, tx) in &bus_guard.txs {
            for info in nodos_info {
                if &info.id != id {
                    if let Err(e) = tx.send(Mensaje::Meet(info.clone())) {
                        eprintln!("Error enviando Meet a {}: {}", id, e);
                    }
                }
            }
        }
    } else {
        eprintln!("Error: no se pudo obtener lock del Bus en enviar_meet_inicial");
    } else {
        eprintln!("Error: no se pudo obtener lock del Bus en enviar_meet_inicial");
    }
}
