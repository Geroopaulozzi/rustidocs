use crate::bus::{Bus, Mensaje};
use crate::nodo::Nodo; 
use crate::nodo_info::NodoInfo;
use std::sync::mpsc::Receiver;

pub fn run_nodo(mut nodo: Nodo, rx: Receiver<Mensaje>, mut bus: Bus) {
    loop {
        if let Ok(msg) = rx.recv() {
            match msg {
                Mensaje::Meet(info) => {
                    println!("[{}] Recibí MEET de {}", nodo.info.id, info.id);
                    nodo.tabla_nodos.insert(info.id.clone(), info.clone());
                    // reenviar a otros
                    bus.broadcast(&nodo.info.id, Mensaje::Meet(info));
                }
                Mensaje::Ping(id) => {
                    println!("[{}] Recibí PING de {}", nodo.info.id, id);
                    bus.enviar_a(&id, Mensaje::Pong(nodo.info.id.clone()));
                }
                Mensaje::Pong(id) => {
                    println!("[{}] Recibí PONG de {}", nodo.info.id, id);
                }
            }
        }
    }
}