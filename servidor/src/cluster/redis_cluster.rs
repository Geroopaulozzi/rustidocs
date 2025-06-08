use crate::cluster::bus::{Bus, Mensaje};
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::nodo_thread::run_nodo;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

pub fn inicializar_cluster_con_bus(cant_masters: usize) -> (Bus, Vec<Arc<Mutex<Nodo>>>) {
    let mut bus = Bus::new();
    let mut nodos = Vec::new();
    let mut nodos_info = Vec::new();
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let mut port_base = 7000;
    let mut nodo_id_counter = 0;

    for _ in 0..cant_masters {
        crear_master_con_replicas(
            &mut bus,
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
    bus: &mut Bus,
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

    bus.registrar_nodo(&master_id, tx);
    nodos.push(master.clone());
    nodos_info.push(master_info.clone());

    let bus_clonado = bus.clone_bus();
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

        bus.registrar_nodo(&replica_id, tx_r);
        nodos.push(replica.clone());
        nodos_info.push(replica_info.clone());

        let bus_clonado = bus.clone_bus();
        thread::spawn(move || run_nodo(replica, rx_r, bus_clonado));

        *nodo_id_counter += 1;
        *port_base += 1;
    }
}

fn asignar_slots(nodos: &[Arc<Mutex<Nodo>>]) {
    let total_slots = 16384;
    let masters: Vec<_> = nodos
        .iter()
        .filter(|n| n.lock().unwrap().info.es_master)
        .cloned()
        .collect();

    let slots_por_nodo = total_slots / masters.len();

    for (i, nodo_arc) in masters.iter().enumerate() {
        let start = i * slots_por_nodo;
        let end = if i == masters.len() - 1 {
            total_slots
        } else {
            (i + 1) * slots_por_nodo
        };
        let mut nodo = nodo_arc.lock().unwrap();
        nodo.set_slots((start as u16..end as u16).collect());
    }
}

fn enviar_meet_inicial(bus: &Bus, nodos_info: &[NodoInfo]) {
    for (id, tx) in &bus.txs {
        for info in nodos_info {
            if &info.id != id {
                let _ = tx.send(Mensaje::Meet(info.clone()));
            }
        }
    }
}
