use crc16::{State, ARC};
use crate::nodo::Nodo;
use std::collections::HashMap;

pub struct RedisCluster {
    pub nodos: HashMap<String, Nodo>,
    pub asignacion_slots: HashMap<u16, String>, // slot -> nodo_id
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
}

pub fn calcular_slot(clave: &str) -> u16 {
    let crc = State::<ARC>::calculate(clave.as_bytes());
    crc % 16384
}