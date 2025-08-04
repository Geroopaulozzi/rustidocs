use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use common::element::Element;
use std::sync::{Arc, Mutex};
use std::collections::HashSet;

pub fn new_command_handler(
    mensaje: &Element,
    nodo: &Arc<Mutex<Nodo>>,
    bus: &ClusterBus,
) -> Element {
    let args = match mensaje {
        Element::List(elems) if !elems.is_empty() => elems,
        _ => return Element::ErrorType("ERR comando mal formado".into()),
    };

    let comando = match &args[0] {
        Element::RedisString(cmd) => cmd.to_uppercase(),
        _ => return Element::ErrorType("ERR comando no reconocido".into()),
    };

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

    nodo.log_info(&format!(
        "[{}] Ejecutando {} '{}', slot calculado: {}",
        nodo.info.id, comando, clave, slot
    ));
    nodo.log_info(&format!(
        "[{}] Mis slots: {}",
        nodo.info.id,
        format_slots(&nodo.info.slots)
    ));

    if !nodo.info.slots.contains(&slot) {
        if let Some(info) = buscar_duenio_slot(&nodo, slot) {
            let ip_port = format!("{}:{}", info.ip, info.puerto_clientes);
            nodo.log_info(&format!(
                "[{}] Encontré dueño del slot {} → {}",
                nodo.info.id, slot, info.id
            ));
            return Element::ErrorType(format!("-MOVED {} {}", slot, ip_port));
        } else {
            nodo.log_error(&format!(
                "[{}] Nadie tiene el slot {}, devolviendo CLUSTERDOWN",
                nodo.info.id, slot
            ));
            return Element::ErrorType("-CLUSTERDOWN Slot sin dueño".into());
        }
    }

    match comando.as_str() {
        "SET" => handle_set(&mut nodo, &clave, args.get(2), mensaje, bus),
        "GET" => handle_get(&nodo, &clave),
        "DEL" => handle_del(&mut nodo, &clave, mensaje),
        "SADD" => handle_sadd(&mut nodo, &clave, None, mensaje),
        "SMEMBERS" => handle_smembers(&nodo, &clave, None, mensaje),
        _ => Element::ErrorType(format!("ERR comando no soportado: {}", comando)),
    }
}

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

fn cluster_nodes(nodo: &Arc<Mutex<Nodo>>) -> Element {
    let n = match nodo.lock() {
        Ok(n) => n,
        Err(_) => return Element::ErrorType("ERR no se pudo acceder al nodo".into()),
    };

    let mut resultado = vec![];

    n.log_info(&format!("[{}] === CLUSTER NODES ===", n.info.id));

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

        n.log_info(&format!("[{}] {}", n.info.id, linea));
        resultado.push(Element::RedisString(linea));
    }

    Element::List(resultado)
}

pub fn handle_set(
    nodo: &mut Nodo,
    clave: &str,
    valor_opt: Option<&Element>,
    _mensaje_original: &Element,
    bus: &ClusterBus,
) -> Element {
    let valor = match valor_opt {
        Some(Element::RedisString(v)) => v.clone(),
        _ => return Element::ErrorType("ERR valor inválido para SET".into()),
    };

    match nodo.db.try_write() {
        Ok(mut db) => {
            db.insert(clave.to_string(), Element::RedisString(valor.clone()));

            nodo.log_info(&format!(
                "[{}] Replicando SET a {} réplicas",
                nodo.info.id,
                nodo.replicas.len()
            ));
            for r in &nodo.replicas {
                nodo.log_info(&format!("[{}] Réplica destino: {}", nodo.info.id, r.id));
            }

            for replica in &nodo.replicas {
                if let Err(error) = bus.enviar_a(
                    &replica.id,
                    &Mensaje::ReplicaSet {
                        clave: clave.to_string(),
                        valor: valor.clone(),
                    },
                ) {
                    nodo.log_error(&format!(
                        "[{}] Error al comunicar a la réplica {}: {}",
                        nodo.info.id, replica.id, error
                    ));
                }
            }

            Element::RedisString("OK".into())
        }
        Err(_) => Element::ErrorType("ERR acceso concurrente a la base".into()),
    }
}

fn handle_get(nodo: &Nodo, clave: &str) -> Element {
    match nodo.db.try_read() {
        Ok(db) => match db.get(clave) {
            Some(val) => val.clone(),
            None => Element::RedisString("(nil)".into()),
        },
        Err(_) => Element::ErrorType("ERR acceso concurrente a la base".into()),
    }
}

pub fn handle_del(nodo: &mut Nodo, clave: &str, _mensaje_original: &Element) -> Element {
    match nodo.db.try_write() {
        Ok(mut db) => {
            db.del(clave);
            Element::RedisString("OK".into())
        }
        Err(_) => Element::ErrorType("ERR acceso concurrente a la base".into()),
    }
}
/// `SADD key member [member ...]`
///
/// Agrega uno o más miembros a un conjunto. Si la clave no existe, se crea.
///
/// # Retorna
/// `Integer(n)` con la cantidad de elementos realmente agregados.
pub fn handle_sadd(
    nodo: &mut Nodo,
    _clave: &str,
    _valor_opt: Option<&Element>,
    mensaje_original: &Element,
) -> Element {
    let items = match extraer_items(mensaje_original, 3) {
        Ok(i) => i,
        Err(e) => return e,
    };

    let key = match extraer_clave(&items[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };

    match nodo.db.try_write() {
        Ok(mut db) => {
            let mut set = match db.get(&key) {
                Some(Element::Set(existing)) => existing.clone(),
                Some(_) => {
                    return Element::ErrorType(
                        "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                    );
                }
                None => HashSet::new(),
            };

            let mut added = 0;
            for member in &items[2..] {
                if set.insert(member.clone()) {
                    added += 1;
                }
            }

            db.insert(key, Element::Set(set));
            Element::Integer(added)
        }
        Err(_) => Element::ErrorType("ERR acceso concurrente a la base".into()),
    }
}

pub fn handle_smembers(
    nodo: &Nodo,
    _clave: &str,
    _valor_opt: Option<&Element>,
    mensaje_original: &Element,
) -> Element {
    let items = match extraer_items(mensaje_original, 2) {
        Ok(i) => i,
        Err(e) => return e,
    };

    let key = match extraer_clave(&items[1]) {
        Ok(k) => k,
        Err(e) => return e,
    };

    match nodo.db.try_read() {
        Ok(db) => match db.get(&key) {
            Some(Element::Set(set)) => Element::Set(set.clone()),
            Some(_) => Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            ),
            None => Element::Set(HashSet::new()),
        },
        Err(_) => Element::ErrorType("ERR acceso concurrente a la base".into()),
    }
}


fn extraer_items(mensaje: &Element, esperado_min: usize) -> Result<&Vec<Element>, Element> {
    if let Element::List(v) = mensaje {
        if v.len() >= esperado_min {
            Ok(v)
        } else {
            Err(Element::ErrorType("ERR wrong number of arguments".into()))
        }
    } else {
        Err(Element::ErrorType("ERR malformed command".into()))
    }
}

fn extraer_clave(item: &Element) -> Result<String, Element> {
    if let Element::RedisString(s) = item {
        Ok(s.clone())
    } else {
        Err(Element::ErrorType("ERR key must be a string".into()))
    }
}
