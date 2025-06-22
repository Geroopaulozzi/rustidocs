//! Módulo de manejo de comandos del cliente en Redis Cluster.
//!
//! Este módulo implementa el `new_command_handler`, una función central que procesa
//! comandos enviados por clientes TCP (como `GET`, `SET`, `DEL` y `CLUSTER NODES`),
//! validando que el nodo tenga el slot correspondiente y devolviendo errores apropiados
//! como `-MOVED` o `-CLUSTERDOWN` cuando corresponde.
//!
//! También se implementan funciones auxiliares como `handle_set`, `handle_get`,
//! `handle_del` y utilidades internas para cálculo de slots y formato de respuestas.

use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use crate::server_logger::Event;
use common::element::Element;
use std::sync::{Arc, Mutex};

/// Maneja un comando enviado por un cliente Redis y devuelve la respuesta apropiada.
///
/// Este manejador verifica la validez del comando, determina si el nodo posee el slot
/// de la clave, y en caso contrario, responde con `-MOVED` o `-CLUSTERDOWN`.
///
/// Actualmente soporta:
/// - `SET clave valor`
/// - `GET clave`
/// - `DEL clave`
/// - `CLUSTER NODES`
///
/// # Argumentos
/// * `mensaje` - Comando Redis serializado como `Element::List`.
/// * `nodo` - Referencia al nodo que atiende la solicitud.
/// * `client_id` - Identificador del cliente (usado para logging).
///
/// # Retorna
/// Un `Element` con la respuesta Redis apropiada.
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

    // CLUSTER NODES
    if comando == "CLUSTER" {
        if let Some(Element::RedisString(subcmd)) = args.get(1) {
            if subcmd.to_uppercase() == "NODES" {
                return cluster_nodes(nodo);
            }
        }
        return Element::ErrorType("ERR subcomando CLUSTER no soportado".into());
    }

    let clave = match args.get(1) {
        Some(Element::RedisString(s)) => s.clone(),
        _ => return Element::ErrorType("ERR falta clave o no es string".into()),
    };

    let slot = calcular_slot(&clave);

    let mut nodo = match nodo.lock() {
        Ok(n) => n,
        Err(_) => return Element::ErrorType("ERR no se pudo acceder al nodo".into()),
    };

    println!(
        "[{}] Ejecutando {} '{}', slot calculado: {}",
        nodo.info.id, comando, clave, slot
    );
    println!(
        "[{}] Mis slots: {}",
        nodo.info.id,
        format_slots(&nodo.info.slots)
    );

    if !nodo.info.slots.contains(&slot) {
        println!(
            "[{}] No tengo el slot {}, buscando dueño...",
            nodo.info.id, slot
        );

        for (id, info) in &nodo.tabla_nodos {
            println!(
                "[{}] Nodo {} - Estado: {:?}, es_master: {}, slots: {}",
                nodo.info.id,
                id,
                info.estado,
                info.es_master,
                format_slots(&info.slots)
            );
        }

        if let Some(info) = buscar_duenio_slot(&nodo, slot) {
            let ip_port = format!("{}:{}", info.ip, info.puerto_clientes);
            println!(
                "[{}] Encontré dueño del slot {} → {}",
                nodo.info.id, slot, info.id
            );
            return Element::ErrorType(format!("-MOVED {} {}", slot, ip_port));
        } else {
            println!(
                "[{}] Nadie tiene el slot {}, devolviendo CLUSTERDOWN",
                nodo.info.id, slot
            );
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

/// Calcula el slot hash de una clave utilizando CRC16 mod 16384.
fn calcular_slot(clave: &str) -> u16 {
    use crc16::{State, XMODEM};
    State::<XMODEM>::calculate(clave.as_bytes()) % 16384
}

/// Busca en la tabla de nodos quién es el dueño actual del slot especificado.
fn buscar_duenio_slot(nodo: &Nodo, slot: u16) -> Option<NodoInfo> {
    nodo.tabla_nodos
        .values()
        .find(|info| info.estado == Estado::Active && info.es_master && info.slots.contains(&slot))
        .cloned()
}

/// Formatea los primeros slots para impresión.
fn format_slots(slots: &[u16]) -> String {
    if slots.is_empty() {
        return "ninguno".to_string();
    }

    let mut parts = vec![];
    for s in slots.iter().take(5) {
        parts.push(s.to_string());
    }
    if slots.len() > 5 {
        parts.push("...".to_string());
    }
    parts.join(", ")
}

/// Maneja el comando `CLUSTER NODES`, devolviendo una lista de nodos y sus slots.
fn cluster_nodes(nodo: &Arc<Mutex<Nodo>>) -> Element {
    let n = match nodo.lock() {
        Ok(n) => n,
        Err(_) => return Element::ErrorType("ERR no se pudo acceder al nodo".into()),
    };

    let mut resultado = vec![];

    println!("[{}] === CLUSTER NODES ===", n.info.id);

    for (id, info) in &n.tabla_nodos {
        let linea = format!(
            "{} {}:{} estado={:?} rol={} slots=({}): {}",
            id,
            info.ip,
            info.puerto_clientes,
            info.estado,
            if info.es_master { "master" } else { "replica" },
            info.slots.len(),
            format_slots(&info.slots)
        );

        println!("[{}] {}", n.info.id, linea);
        resultado.push(Element::RedisString(linea));
    }

    Element::List(resultado)
}

/// Maneja el comando `SET clave valor`.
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
            _ = logger.send(Event::Information(format!(
                "value:{} SET on KEY: {}",
                valor.clone(),
                clave
            )));
            Element::RedisString("OK".into())
        }
        Err(_) => {
            _ = logger.send(Event::Information(
                "ERR acceso concurrente a la base".to_string(),
            ));
            Element::ErrorType("ERR acceso concurrente a la base".into())
        }
    }
}

/// Maneja el comando `GET clave`.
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

/// Maneja el comando `DEL clave`.
pub fn handle_del(
    nodo: &mut Nodo,
    clave: &str,
    _mensaje_original: &Element,
    client_id: usize,
) -> Element {
    match nodo.db.try_write() {
        Ok(mut db) => {
            db.del(clave);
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
