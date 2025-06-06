use crc16::{State, ARC};
use std::sync::atomic::{AtomicUsize, Ordering};
use crate::cluster::nodo::Nodo;
use std::collections::HashMap;

use std::net::{IpAddr, Ipv4Addr};
use std::thread;
use std::time::Duration;

use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::peer::enviar_meet;
use crate::cluster::peer;

use crate::cluster::bus::iniciar_cluster_bus;
use std::sync::{Arc, Mutex};

pub struct RedisCluster {
    pub nodos: HashMap<String, Arc<Mutex<Nodo>>>,
    pub asignacion_slots: HashMap<u16, String>,
}

impl RedisCluster {
    pub fn new() -> Self {
        RedisCluster {
            nodos: HashMap::new(),
            asignacion_slots: HashMap::new(),
        }
    }

    pub fn agregar_nodo(&mut self, id: String, nodo: Arc<Mutex<Nodo>>, slots: Vec<u16>) {
        for slot in &slots {
            self.asignacion_slots.insert(*slot, id.clone());
        }

        if let Ok(mut nodo_bloqueado) = nodo.lock() {
            nodo_bloqueado.set_slots(slots);
        } else {
            eprintln!("[ERROR] No se pudo bloquear el nodo para asignar slots: {}", id);
        }

        self.nodos.insert(id, nodo);
    }

    pub fn ejecutar_comando(&mut self, clave: &str, comando: &str, valor: Option<String>) -> String {
        let slot = calcular_slot(clave);
        if let Some(nodo_id) = self.asignacion_slots.get(&slot) {
            if let Some(nodo_arc) = self.nodos.get(nodo_id) {
                if let Ok(mut nodo) = nodo_arc.lock() {
                    nodo.manejar_comando(clave, comando, valor)
                } else {
                    "ERR: fallo al bloquear nodo".to_string()
                }
            } else {
                "ERR: nodo no encontrado".to_string()
            }
        } else {
            "ERR: slot sin asignar".to_string()
        }
    }

    pub fn inicializar() -> RedisCluster {
        let base_ip: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
        let base_puerto = 7000;
        let mut cluster = RedisCluster::new();
        let total_slots = 16384;
        let slots_por_master = total_slots / 3;
    
        let listos = Arc::new(AtomicUsize::new(0));
    
        for i in 0..3 {
            let id_master = format!("master-{}", i);
            let puerto_clientes_master = base_puerto + i;
            let puerto_cluster_master = puerto_clientes_master + 1000;
    
            let master = Arc::new(Mutex::new(Nodo::new(
                &id_master,
                base_ip,
                puerto_clientes_master,
                puerto_cluster_master,
                true,
            )));
    
            let inicio = i * slots_por_master;
            let fin = if i == 2 { total_slots } else { inicio + slots_por_master };
            let slots = (inicio as u16..fin as u16).collect::<Vec<u16>>();
            cluster.agregar_nodo(id_master.clone(), Arc::clone(&master), slots);
    
            {
                let listos_clone = Arc::clone(&listos);
                let nodo_clon = Arc::clone(&master);
                thread::spawn(move || {
                    iniciar_cluster_bus(puerto_cluster_master, nodo_clon, listos_clone);
                });
            }
    
            for j in 0..2 {
                let id_replica = format!("replica-{}-{}", i, j);
                let puerto_clientes_replica = base_puerto + 3 + i * 2 + j;
                let puerto_cluster_replica = puerto_clientes_replica + 1000;
    
                let replica = Arc::new(Mutex::new(Nodo::new(
                    &id_replica,
                    base_ip,
                    puerto_clientes_replica,
                    puerto_cluster_replica,
                    false,
                )));
    
                cluster.nodos.insert(id_replica.clone(), Arc::clone(&replica));
    
                {
                    let listos_clone = Arc::clone(&listos);
                    let nodo_clon = Arc::clone(&replica);
                    thread::spawn(move || {
                        iniciar_cluster_bus(puerto_cluster_replica, nodo_clon, listos_clone);
                    });
                }
    
                if let Some(master_nodo_arc) = cluster.nodos.get(&id_master) {
                    if let Ok(mut master_nodo) = master_nodo_arc.lock() {
                        master_nodo.agregar_replica(NodoInfo::new(
                            &id_replica,
                            base_ip,
                            puerto_clientes_replica,
                            puerto_cluster_replica,
                            false,
                        ));
                    }
                }
            }
        }
    
        // Esperar a que todos los buses estén levantados
        while listos.load(Ordering::SeqCst) < cluster.nodos.len() {
            thread::sleep(Duration::from_millis(100));
        }
    
        // Enviar MEET desde master-0 al resto de nodos
        if let Some(master0) = cluster.nodos.get("master-0") {
            let master0_info = master0.lock().unwrap().info.clone();
            for (id, nodo) in &cluster.nodos {
                if id != "master-0" {
                    let info = nodo.lock().unwrap().info.clone();
                    let _ = peer::enviar_meet(
                        &info.ip.to_string(),
                        info.puerto_cluster,
                        &master0_info.id,
                    );
                }
            }
        }
    
        cluster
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