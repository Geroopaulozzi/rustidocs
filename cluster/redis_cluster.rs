use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::NodoInfo;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};

pub struct Cluster {
    pub nodos: Vec<Nodo>,
}

impl Cluster {
    pub fn inicializar() -> Self {
        let mut nodos = Vec::new();
        let base_ip: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
        let base_puerto = 7000;

        for i in 0..3 {
            let id_master = format!("master-{}", i);
            let mut master = Nodo::new(id_master.clone(), base_ip, base_puerto + i, true);

            for j in 0..2 {
                let id_replica = format!("replica-{}-{}", i, j);
                let replica_info = NodoInfo::new(id_replica, base_ip, base_puerto + 3 + i * 2 + j, false);
                master.agregar_replica(replica_info);
            }

            nodos.push(master);
        }

        Cluster { nodos }
    }

    pub fn imprimir_topologia(&self) {
        for nodo in &self.nodos {
            println!(
                "Nodo {} [{}:{}] MASTER: {} | Slots: {:?}",
                nodo.id, nodo.ip, nodo.puerto, nodo.es_master, nodo.slots
            );
            for replica in &nodo.replicas {
                println!(
                    "  Replica {} [{}:{}] Estado: {:?}",
                    replica.id, replica.ip, replica.puerto, replica.estado
                );
            }
        }
    }
}
