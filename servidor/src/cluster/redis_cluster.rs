use crc16::{State, ARC};
use crate::cluster::nodo::Nodo;
use std::collections::HashMap;

use std::net::{IpAddr, Ipv4Addr};
use std::thread;
use std::time::Duration;

use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::bus::iniciar_cluster_bus;

pub struct RedisCluster {
    pub nodos: HashMap<String, Nodo>,
    pub asignacion_slots: HashMap<u16, String>,
}

impl RedisCluster {
    pub fn new() -> Self {
        RedisCluster {
            nodos: HashMap::new(),
            asignacion_slots: HashMap::new(),
        }
    }

    pub fn agregar_nodo(&mut self, id: String, mut nodo: Nodo, slots: Vec<u16>) {
        for slot in &slots {
            self.asignacion_slots.insert(*slot, id.clone());
        }
        nodo.set_slots(slots);
        self.nodos.insert(id, nodo);
    }

    pub fn ejecutar_comando(&mut self, clave: &str, comando: &str, valor: Option<String>) -> String {
        let slot = calcular_slot(clave);
        if let Some(nodo_id) = self.asignacion_slots.get(&slot) {
            if let Some(nodo) = self.nodos.get_mut(nodo_id) {
                nodo.manejar_comando(clave, comando, valor)
            } else {
                "ERR nodo no encontrado".to_string()
            }
        } else {
            "ERR slot sin asignar".to_string()
        }
    }

    pub fn inicializar() -> RedisCluster {
        
        let base_ip: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
        let base_puerto = 7000;
        let mut cluster = RedisCluster::new();

        let total_slots = 16384;
        let slots_por_master = total_slots / 3;

        for i in 0..3 {
            let id_master = format!("master-{}", i);
            let puerto_clientes_master = base_puerto + i;
            let puerto_cluster_master = puerto_clientes_master + 1000;

            // Crear nodo master
            let master = Nodo::new(&id_master.clone(), base_ip, puerto_clientes_master, puerto_cluster_master, true);

            // Asignar slots al master
            let inicio = i * slots_por_master;
            let fin = if i == 2 {
                total_slots // Último se queda con el sobrante
            } else {
                inicio + slots_por_master
            };
            let slots = (inicio as u16..fin as u16).collect::<Vec<u16>>();

            cluster.agregar_nodo(id_master.clone(), master, slots);

            // Iniciar bus del master
            let id_clone = id_master.clone();
            thread::spawn(move || {
                iniciar_cluster_bus(puerto_cluster_master, id_clone);
            });

            for j in 0..2 {
            let id_replica = format!("replica-{}-{}", i, j);
            let puerto_clientes_replica = base_puerto + 3 + i * 2 + j;
            let puerto_cluster_replica = puerto_clientes_replica + 1000;

            // Crear nodo réplica completo
            let replica = Nodo::new(
                &id_replica,
                base_ip,
                puerto_clientes_replica,
                puerto_cluster_replica,
                false, // <- claramente no es master
            );

            // Agregar la réplica al cluster global
            cluster.nodos.insert(id_replica.clone(), replica);

            // Iniciar bus del réplica
            let id_clone = id_replica.clone();
            thread::spawn(move || {
                iniciar_cluster_bus(puerto_cluster_replica, id_clone);
            });

            // Informar al master que esta es una de sus réplicas
            if let Some(master_nodo) = cluster.nodos.get_mut(&id_master) {
                master_nodo.agregar_replica(NodoInfo::new(
                    &id_replica,
                    base_ip,
                    puerto_clientes_replica,
                    puerto_cluster_replica,
                    false,
                ));
            } else {
                eprintln!("Error: no se encontró el nodo master {} en el cluster", id_master);
            }
        }

        // Esperamos que todos los buses estén levantados
        thread::sleep(Duration::from_millis(500));
        }
        return cluster;
    }
}

pub fn calcular_slot(clave: &str) -> u16 {
    let crc = State::<ARC>::calculate(clave.as_bytes());
    crc % 16384
}


#[test]
fn test_cantidad_de_nodos_es_nueve() {
    // Arrange & Act
    let cluster = RedisCluster::inicializar();

    // Assert
    assert_eq!(cluster.nodos.len(), 9);
}