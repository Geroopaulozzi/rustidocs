use crate::cluster::nodo_info::NodoInfo;
use crate::redis_commands::pubsub::PubSubRegistry;
use crate::infrastructure::Infrastructure;
use crc16::*;
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;

use common::element::Element;

#[derive(Clone)]
pub struct Nodo {
    pub info: NodoInfo,
    pub replicas: Vec<NodoInfo>,
    pub db: Arc<RwLock<Infrastructure>>,
    pub tabla_nodos: HashMap<String, NodoInfo>,
    pub votos_recibidos: HashMap<String, HashSet<String>>,
    pub pubsub_registry: Arc<PubSubRegistry>,
}

impl Nodo {
    pub fn new(
        id: &str,
        ip: IpAddr,
        puerto_clientes: u16,
        puerto_cluster: u16,
        es_master: bool,
    ) -> Self {
        Nodo {
            info: NodoInfo::new(id, ip, puerto_clientes, puerto_cluster, es_master),
            replicas: Vec::new(),
            db: Arc::new(RwLock::new(Infrastructure::new())),
            tabla_nodos: HashMap::new(),
            votos_recibidos: HashMap::new(),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    pub fn set_slots(&mut self, slots: Vec<u16>) {
        self.slots = slots;
    }

    // pub fn manejar_comando(
    //     &mut self,
    //     clave: &str,
    //     comando: &str,
    //     valor: Option<String>,
    //     bus: &mut Bus,
    // ) -> String {
    //     let slot = State::<XMODEM>::calculate(clave.as_bytes()) % 16384;

        if !self.slots.contains(&(slot as u16)) {
            return format!(
                "-MOVED {} {}:{}",
                slot, self.info.ip, self.info.puerto_clientes
            );
        }

    //     match comando {
    //         "GET" => {
    //             if let Some(elem) = self.db.get(clave) {
    //                 elem.to_string()
    //             } else {
    //                 "(nil)".to_string()
    //             }
    //         }
    //         "SET" => {
    //             if let Some(v) = valor {
    //                 self.db
    //                     .insert(clave.to_string(), Element::RedisString(v.clone()));
    //                 self.info.repl_offset += 1;
    //                 for replica in &self.replicas {
    //                     bus.enviar_a(
    //                         &replica.id,
    //                         Mensaje::ReplicaSet {
    //                             clave: clave.to_string(),
    //                             valor: v.clone(),
    //                         },
    //                     );
    //                 }
    //                 "OK".to_string()
    //             } else {
    //                 "ERR missing value".to_string()
    //             }
    //         }
    //         _ => "ERR unknown command".to_string(),
    //     }
    // }
}

#[test]
fn test_slots_se_asignan_correctamente() {
    let id = "abc123".to_string();
    let ip_str = "127.0.0.1";
    let ip: IpAddr = ip_str.parse().unwrap();
    let puerto = 7000;
    let slots = vec![0, 1, 2];

    let mut nodo = Nodo::new(&id, ip, puerto, puerto + 10000, true);
    nodo.slots = slots.clone();
    nodo.slots = slots.clone();

//     assert_eq!(nodo.info.id, id);
//     assert_eq!(nodo.slots, slots);
// }
