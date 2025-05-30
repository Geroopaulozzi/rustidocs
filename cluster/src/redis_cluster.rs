use crate::nodo::Nodo;
use crate::nodo_info::NodoInfo;
use std::net::{IpAddr, Ipv4Addr};

pub struct Cluster {
    pub nodos: Vec<Nodo>,
}

impl Cluster {
    pub fn inicializar() -> Self {
        let mut nodos = Vec::new();
        let base_ip = "127.0.0.1";
        let base_puerto = 7000;

        for i in 0..3 {
            let id_master = format!("master-{}", i);
            let master_info = NodoInfo::new(&id_master, base_ip, base_puerto + i, base_puerto + i + 10000, true);
            let mut master = Nodo::new(master_info);

            for j in 0..2 {
                let id_replica = format!("replica-{}-{}", i, j);
                let replica_info = NodoInfo::new(&id_replica, base_ip, base_puerto + 3 + i * 2 + j, base_puerto + 3 + i * 2 + j + 10000, false);
                master.agregar_replica(replica_info);
            }

            nodos.push(master);
        }

        Cluster { nodos }
    }

    pub fn imprimir_topologia(&self) {
        for nodo in &self.nodos {
            println!(
                "Nodo {} [{}:{}] MASTER: {}",
                nodo.info.id, nodo.info.ip, nodo.info.puerto_clientes, nodo.info.es_master
            );
            for replica in &nodo.replicas {
                println!(
                    "  Replica {} [{}:{}]",
                    replica.id, replica.ip, replica.puerto_clientes
                );
            }
        }
    }

    pub fn conectar_nodos(&self) {
        for nodo in &self.nodos {
            crate::bus::iniciar_cluster_bus(nodo.info.puerto_cluster, nodo.info.id.clone());
        }

        std::thread::sleep(std::time::Duration::from_millis(500));

        for nodo in &self.nodos {
            for otro in &self.nodos {
                if nodo.info.id != otro.info.id {
                    crate::peer::enviar_meet("127.0.0.1", otro.info.puerto_cluster, &nodo.info.id);
                }
            }
        }
    }
}
