use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use common::element::Element;

use crate::server_logger::Event;
use std::sync::{Arc, Mutex};

pub fn new_command_handler(
    mensaje: &Element,
    nodo: &Arc<Mutex<Nodo>>,
    client_id: usize,
) -> Element {
    let args = match mensaje {
        Element::List(elems) if !elems.is_empty() => elems,
        _ => return Element::ErrorType("ERR comando mal formado".into()),
    };

    let comando = match &args[0] {
        Element::RedisString(cmd) => cmd.to_uppercase(),
        _ => return Element::ErrorType("ERR comando no reconocido".into()),
    };

    let clave = match args.get(1) {
        Some(Element::RedisString(s)) => s.clone(),
        _ => return Element::ErrorType("ERR falta clave o no es string".into()),
    };

    let slot = calcular_slot(&clave);

    let mut nodo = match nodo.lock() {
        Ok(n) => n,
        Err(_) => return Element::ErrorType("ERR no se pudo acceder al nodo".into()),
    };

    if !nodo.info.slots.contains(&slot) {
        if let Some(info) = buscar_duenio_slot(&nodo, slot) {
            let ip_port = format!("{}:{}", info.ip, info.puerto_clientes);
            return Element::ErrorType(format!("-MOVED {} {}", slot, ip_port));
        } else {
            return Element::ErrorType("-CLUSTERDOWN Slot sin dueño".into());
        }
    }
    match comando.as_str() {
        "SET" => handle_set(&mut nodo, &clave, args.get(2), mensaje, client_id),
        "GET" => handle_get(&nodo, &clave, client_id),
        "DEL" => handle_del(&mut nodo, &clave, mensaje, client_id),
        _ => {
            _ = nodo
                .get_logger_sender()
                .send(Event::ErrorEvent("Comando no soportado".to_string()));
            Element::ErrorType(format!("ERR comando no soportado: {}", comando))
        }
    }
}

// ========================== FUNCIONES AUXILIARES ==========================

fn calcular_slot(clave: &str) -> u16 {
    use crc16::{State, XMODEM};
    State::<XMODEM>::calculate(clave.as_bytes()) % 16384
}

fn buscar_duenio_slot(nodo: &Nodo, slot: u16) -> Option<NodoInfo> {
    nodo.tabla_nodos
        .values()
        .find(|info| info.estado == Estado::Active && info.es_master && info.slots.contains(&slot))
        .cloned()
}

pub fn handle_set(
    nodo: &mut Nodo,
    clave: &str,
    valor_opt: Option<&Element>,
    _mensaje_original: &Element,
    client_id: usize,
) -> Element {
    let logger = nodo.get_logger_sender();

    let valor = match valor_opt {
        Some(v) => v.clone(),

        None => {
            _ = logger
                .clone()
                .send(Event::ErrorEvent("ERR falta valor para SET".to_string()));
            return Element::ErrorType("ERR falta valor para SET".into());
        }
    };
    _ = logger.send(Event::Information(format!(
        "client: {} is trying to SET: {} on KEY: {}",
        client_id,
        valor.clone(),
        clave
    )));
    match nodo.db.try_write() {
        Ok(mut db) => {
            db.insert(clave.to_string(), valor.clone());

            // // Replicación
            // if let Ok(b) = bus.lock() {
            //     for replica in &nodo.replicas {
            //         let _ = b.enviar_a(&replica.id, Mensaje::ReplicaSet(mensaje_original.clone()));
            //     }
            // }
            _ = logger.send(Event::Information(format!(
                "value:{} SET on KEY: {}",
                valor.clone(),
                clave
            )));
            Element::RedisString("OK".into())
        }

        Err(_) => {
            _ = logger.send(Event::Information(format!(
                "value:{} SET on KEY: {}",
                valor.clone(),
                clave
            )));
            Element::ErrorType("ERR acceso concurrente a la base".into())
        }
    }
}

fn handle_get(nodo: &Nodo, clave: &str, client_id: usize) -> Element {
    let logger = nodo.get_logger_sender();
    _ = logger.send(Event::Information(format!(
        "client: {} is trying to GET: {}",
        client_id, clave
    )));
    match nodo.db.try_read() {
        Ok(db) => match db.get(clave) {
            Some(val) => val.clone(),
            None => Element::RedisString("(nil)".into()),
        },
        Err(_) => {
            _ = logger.send(Event::Information(
                "ERR acceso concurrente a la base".to_string(),
            ));
            Element::ErrorType("ERR acceso concurrente a la base".into())
        }
    }
}

pub fn handle_del(
    nodo: &mut Nodo,
    clave: &str,
    _mensaje_original: &Element,
    client_id: usize,
) -> Element {
    match nodo.db.try_write() {
        Ok(mut db) => {
            db.del(clave);

            // // Replicación
            // if let Ok(b) = bus.lock() {
            //     for replica in &nodo.replicas {
            //         let _ = b.enviar_a(&replica.id, Mensaje::ReplicaSet(mensaje_original.clone()));
            //     }
            // }
            _ = nodo.get_logger_sender().send(Event::Information(format!(
                "client: {} deleted KEY: {}",
                client_id, clave
            )));
            Element::RedisString("OK".into())
        }
        Err(_) => {
            _ = nodo.get_logger_sender().send(Event::Information(
                "ERR acceso concurrente a la base".to_string(),
            ));
            Element::ErrorType("ERR acceso concurrente a la base".into())
        }
    }
}
