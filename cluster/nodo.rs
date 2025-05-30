use crate::cluster::nodo_info::NodoInfo;
use std::net::IpAddr;

#[derive(Debug)]
pub struct Nodo {
    pub id: String,
    pub ip: IpAddr,
    pub puerto: u16,
    pub es_master: bool,
    pub replicas: Vec<NodoInfo>,
    pub slots: Vec<u16>,
}

impl Nodo {
    pub fn new(id: String, ip: IpAddr, puerto: u16, es_master: bool) -> Self {
        Nodo {
            id,
            ip,
            puerto,
            es_master,
            replicas: Vec::new(),
            slots: Vec::new(),
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    pub fn asignar_slots(&mut self, slots: Vec<u16>) {
        self.slots = slots;
    }
}

