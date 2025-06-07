use crate::nodo::{Nodo, NodoInfo};
use crate::bus::{Bus, Mensaje};
use crate::nodo_thread::run_nodo;

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

pub fn inicializar_cluster_con_bus(cant_masters: usize) -> Bus {
    let mut bus = Bus::new();
    let mut handles = Vec::new();

    let mut port_base = 7000;
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let mut nodo_id_counter = 0;

    // Crear masters + réplicas
    for i in 0..cant_masters {
        let master_id = format!("nodo_{}", nodo_id_counter);
        let master = Nodo::new(&master_id, ip, port_base, port_base + 1000, true);
        let (tx, rx) = mpsc::channel();

        bus.registrar_nodo(&master_id, tx.clone());

        // Lanzar thread del master
        let bus_clonado = bus.clone_bus(); // Usa Arc<Mutex<>> si es necesario
        let master_clonado = master.clone();
        handles.push(thread::spawn(move || {
            run_nodo(master_clonado, rx, bus_clonado);
        }));

        nodo_id_counter += 1;
        port_base += 1;

        // Réplicas
        for _ in 0..2 {
            let replica_id = format!("nodo_{}", nodo_id_counter);
            let replica = Nodo::new(&replica_id, ip, port_base, port_base + 1000, false);
            let (tx_r, rx_r) = mpsc::channel();

            bus.registrar_nodo(&replica_id, tx_r.clone());

            let bus_clonado = bus.clone_bus();
            let replica_clonada = replica.clone();
            handles.push(thread::spawn(move || {
                run_nodo(replica_clonada, rx_r, bus_clonado);
            }));

            nodo_id_counter += 1;
            port_base += 1;
        }
    }

    // Sleep chiquito para que todos los threads arranquen
    thread::sleep(Duration::from_millis(100));

    // Broadcast de MEET para iniciar descubrimiento
    let primer_id = "nodo_0".to_string();
    if let Some(tx0) = bus.txs.get(&primer_id) {
        if let Some(nodo0_info) = Some(NodoInfo::new(&primer_id, ip, 7000, 8000, true)) {
            let _ = tx0.send(Mensaje::Meet(nodo0_info));
        }
    }

    bus
}