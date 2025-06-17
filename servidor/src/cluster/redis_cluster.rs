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

    for _ in 0..cant_masters {
        crear_master_con_replicas(
            &bus,
            &bus,
            &mut nodos,
            &mut nodos_info,
            &mut nodo_id_counter,
            &mut port_base,
            ip,
        );
    }

    asignar_slots(&nodos);
    thread::sleep(Duration::from_millis(100));
    enviar_meet_inicial(&bus, &nodos_info);

    (bus, nodos)
}

fn crear_master_con_replicas(
    bus: &Arc<Mutex<Bus>>,
    bus: &Arc<Mutex<Bus>>,
    nodos: &mut Vec<Arc<Mutex<Nodo>>>,
    nodos_info: &mut Vec<NodoInfo>,
    nodo_id_counter: &mut usize,
    port_base: &mut u16,
    ip: IpAddr,
) {
    let master_id = format!("nodo_{}", nodo_id_counter);
    let master_info = NodoInfo::new(&master_id, ip, *port_base, *port_base + 1000, true);
    let master = Arc::new(Mutex::new(Nodo::new(
        &master_id,
        ip,
        *port_base,
        *port_base + 1000,
        true,
    )));
    let (tx, rx) = mpsc::channel();

    if let Ok(mut bus_guard) = bus.lock() {
        bus_guard.registrar_nodo(&master_id, tx);
    } else {
        eprintln!(
            "Error: no se pudo obtener lock del Bus al registrar el master {}",
            master_id
        );
        return;
    }

    nodos.push(master.clone());
    nodos_info.push(master_info.clone());

    let bus_clonado = Arc::clone(bus);
    let bus_clonado = Arc::clone(bus);
    thread::spawn(move || run_nodo(master, rx, bus_clonado));

    *nodo_id_counter += 1;
    *port_base += 1;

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
        let (tx_r, rx_r) = mpsc::channel();

        if let Ok(mut bus_guard) = bus.lock() {
            bus_guard.registrar_nodo(&replica_id, tx_r);
        } else {
            eprintln!(
                "Error: no se pudo obtener lock del Bus al registrar la réplica {}",
                replica_id
            );
            continue;
        }

        nodos.push(replica.clone());
        nodos_info.push(replica_info.clone());

        let bus_clonado = Arc::clone(bus);
        let bus_clonado = Arc::clone(bus);
        thread::spawn(move || run_nodo(replica, rx_r, bus_clonado));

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
        } else {
            eprintln!("Error: no se pudo lockear el master al asignar slots");
        }

        if let Ok(mut nodo) = nodo_arc.lock() {
            nodo.set_slots((start as u16..end as u16).collect());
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
