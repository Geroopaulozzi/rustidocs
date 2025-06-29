//! Comandos de lista compatibles con Redis: `LPUSH`, `LPOP`, `LRANGE`.
//!
//! Estos comandos permiten manipular listas almacenadas en la infraestructura interna,
//! utilizando el tipo `Element::List`.

use crate::infrastructure::Infrastructure;
use crate::server_logger::Event;
use common::element::Element;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

/// Handler del comando `LPUSH`.
///
/// Inserta uno o más elementos al principio de una lista. Si la clave no existe, se crea.
///
/// # Ejemplo RESP esperado:
/// ```text
/// *4\r\n$5\r\nLPUSH\r\n$3\r\nkey\r\n$3\r\nuno\r\n$3\r\ndos\r\n
/// ```
///
/// # Retorna
/// - `Element::Integer(n)` con la nueva longitud de la lista.
/// - `Element::ErrorType` en caso de error de formato o tipo.
pub fn handle_lpush(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a LPUSH with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() >= 2 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k
            } else {
                return Element::ErrorType("ERR key debe ser string".into());
            };

            let vals: Vec<Element> = items[2..].to_vec();

            match infra.write() {
                Ok(mut database) => {
                    let new_len = database.lpush(key, &vals);
                    Element::Integer(new_len as i32)
                }
                Err(_) => Element::ErrorType(
                    "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
                ),
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LPUSH".into()),
        _ => Element::ErrorType("ERR malformed LPUSH command".into()),
    }
}

/// Handler del comando `LPOP`.
///
/// Elimina y devuelve el primer elemento de la lista. Si la lista no existe o está vacía,
/// retorna un `Binary([])` (equivalente a `nil` RESP).
///
/// # Ejemplo RESP esperado:
/// ```text
/// *2\r\n$4\r\nLPOP\r\n$3\r\nkey\r\n
/// ```
///
/// # Retorna
/// - `Element` extraído.
/// - `Element::Binary(Vec::new())` si no hay datos.
/// - `Element::ErrorType` en caso de error.
pub fn handle_lpop(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a LPOP with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                match infra.write() {
                    Ok(mut database) => database
                        .lpop(key)
                        .unwrap_or_else(|| Element::Binary(Vec::new())),
                    Err(_) => Element::ErrorType(
                        "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
                    ),
                }
            } else {
                Element::ErrorType("ERR key debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LPOP".into()),
        _ => Element::ErrorType("ERR malformed LPOP command".into()),
    }
}

/// Handler del comando `LRANGE`.
///
/// Devuelve una porción de la lista entre índices `start` y `stop`, ambos inclusive.
/// Soporta índices negativos como en Redis (`-1` para el último elemento).
///
/// # Ejemplo RESP esperado:
/// ```text
/// *4\r\n$6\r\nLRANGE\r\n$3\r\nkey\r\n:0\r\n:-1\r\n
/// ```
///
/// # Retorna
/// - `Element::List` con los elementos solicitados.
/// - `Element::ErrorType` en caso de error de formato o tipo.
pub fn handle_lrange(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a LRANGE with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 4 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k
            } else {
                return Element::ErrorType("ERR key debe ser string".into());
            };

            let start = if let Element::Integer(i) = &items[2] {
                *i as isize
            } else {
                return Element::ErrorType("ERR start must be integer".into());
            };

            let stop = if let Element::Integer(i) = &items[3] {
                *i as isize
            } else {
                return Element::ErrorType("ERR stop must be integer".into());
            };

            match infra.read() {
                Ok(database) => {
                    let slice = database.lrange(key, start, stop);
                    Element::List(slice)
                }
                Err(_) => Element::ErrorType(
                    "ERR no se pudo obtener acceso de lectura a la base de datos".into(),
                ),
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LRANGE".into()),
        _ => Element::ErrorType("ERR malformed LRANGE command".into()),
    }
}
