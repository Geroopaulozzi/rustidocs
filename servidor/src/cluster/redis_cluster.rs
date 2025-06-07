use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::bus::{Bus, Mensaje};
use crate::cluster::nodo_thread::run_nodo;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

pub fn inicializar_cluster_con_bus(cant_masters: usize) -> (Bus, Vec<Arc<Mutex<Nodo>>>) {
    let mut bus = Bus::new();
    let mut handles = Vec::new();
    let mut nodos = Vec::new();
    let mut nodos_info = Vec::new(); // Guardamos los NodoInfo de todos

    let mut port_base = 7000;
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let mut nodo_id_counter = 0;

    // Crear masters + réplicas
    for _i in 0..cant_masters {
        let master_id = format!("nodo_{}", nodo_id_counter);
        let master_info = NodoInfo::new(&master_id, ip, port_base, port_base + 1000, true);
        let master = Arc::new(Mutex::new(Nodo::new(&master_id, ip, port_base, port_base + 1000, true)));
        let (tx, rx) = mpsc::channel();

        bus.registrar_nodo(&master_id, tx.clone());
        nodos.push(master.clone());
        nodos_info.push(master_info.clone());

        let bus_clonado = bus.clone_bus();
        let master_clonado = master.clone();
        handles.push(thread::spawn(move || {
            run_nodo(master_clonado, rx, bus_clonado);
        }));

        nodo_id_counter += 1;
        port_base += 1;

        // Réplicas
        for _ in 0..2 {
            let replica_id = format!("nodo_{}", nodo_id_counter);
            let replica_info = NodoInfo::new(&replica_id, ip, port_base, port_base + 1000, false);
            let replica = Arc::new(Mutex::new(Nodo::new(&replica_id, ip, port_base, port_base + 1000, false)));
            let (tx_r, rx_r) = mpsc::channel();

            bus.registrar_nodo(&replica_id, tx_r.clone());
            nodos.push(replica.clone());
            nodos_info.push(replica_info.clone());

            let bus_clonado = bus.clone_bus();
            let replica_clonada = replica.clone();
            handles.push(thread::spawn(move || {
                run_nodo(replica_clonada, rx_r, bus_clonado);
            }));

            nodo_id_counter += 1;
            port_base += 1;
        }
    }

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


    // Sleep chiquito para que todos los threads arranquen
    thread::sleep(Duration::from_millis(100));

    // Enviamos MEET a cada nodo con todos los demás
    for (id, tx) in &bus.txs {
        for info in &nodos_info {
            if &info.id != id {
                let _ = tx.send(Mensaje::Meet(info.clone()));
            }
        }
    }

    (bus, nodos)
}
