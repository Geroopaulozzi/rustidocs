//! Comandos de tipo string de Redis implementados en Rust.
//!
//! Incluye comandos: `PING`, `GET`, `SET`, `DEL`, `GETSET`, `STRLEN`, `MGET`, `MSET`.

use crate::infrastructure::Infrastructure;
use crate::server_logger::Event;
use common::element::Element;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

/// `PING [message]`
///
/// Devuelve `PONG` si no hay argumentos, o el argumento si existe.
///
/// # Ejemplos
/// - `PING` → `PONG`
/// - `PING hola` → `hola`
pub fn handle_ping(
    args: &Element,
    _db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a PING",
        client_id
    )));
    match args {
        Element::List(items) => match items.len() {
            1 => Element::RedisString("PONG".into()),
            2 => {
                if let Element::RedisString(msg) = &items[1] {
                    Element::RedisString(msg.clone())
                } else {
                    Element::ErrorType("ERR argumento inválido para PING".into())
                }
            }
            _ => Element::ErrorType("ERR demasiados argumentos para PING".into()),
        },
        _ => Element::ErrorType("ERR comando mal formado".into()),
    }
}

/// `SET key value`
///
/// Asigna el valor dado a la clave especificada.
///
/// # Retorna
/// - `OK` si la operación fue exitosa.
/// - Error si los argumentos no son strings.
pub fn handle_set(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SET with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 3 => {
            if let (Element::RedisString(key), Element::RedisString(val)) = (&items[1], &items[2]) {
                match db.write() {
                    Ok(mut database) => {
                        database.insert(key.clone(), Element::RedisString(val.clone()));
                        Element::RedisString("OK".into())
                    }
                    Err(_) => Element::ErrorType(
                        "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
                    ),
                }
            } else {
                Element::ErrorType("ERR argumentos SET deben ser strings".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for SET".into()),
        _ => Element::ErrorType("ERR malformed SET command".into()),
    }
}

/// `GET key`
///
/// Recupera el valor asociado a la clave.
///
/// # Retorna
/// - El valor si existe y es un string.
/// - `Binary(Vec::new())` si no existe.
/// - Error si no es un string.
pub fn handle_get(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a GET with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                match db.read() {
                    Ok(database) => match database.get(key) {
                        Some(Element::RedisString(v)) => Element::RedisString(v.clone()),
                        Some(_) => Element::ErrorType("ERR value is not a string".into()),
                        None => Element::Binary(Vec::new()),
                    },
                    Err(_) => Element::ErrorType(
                        "ERR no se pudo obtener acceso de lectura a la base de datos".into(),
                    ),
                }
            } else {
                Element::ErrorType("ERR argumento GET debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for GET".into()),
        _ => Element::ErrorType("ERR malformed GET command".into()),
    }
}

/// `DEL key`
///
/// Elimina la clave si existe.
///
/// # Retorna
/// - `Integer(1)` si se eliminó.
/// - `Integer(0)` si no existía.
pub fn handle_del(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a DEL with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                match db.write() {
                    Ok(mut database) => {
                        let removed = database.del(key);
                        Element::Integer(if removed { 1 } else { 0 })
                    }
                    Err(_) => Element::ErrorType(
                        "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
                    ),
                }
            } else {
                Element::ErrorType("ERR argumento DEL debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for DEL".into()),
        _ => Element::ErrorType("ERR malformed DEL command".into()),
    }
}

/// `GETSET key value`
///
/// Asigna el nuevo valor a `key` y devuelve el anterior.
///
/// # Retorna
/// - Valor anterior (o nil si no existía).
pub fn handle_getset(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a GETSET with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 3 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k.clone()
            } else {
                return Element::ErrorType("ERR key must be a string".into());
            };

            let new_val = if let Element::RedisString(v) = &items[2] {
                v.clone()
            } else {
                return Element::ErrorType("ERR value must be a string".into());
            };

            match db.write() {
                Ok(mut database) => {
                    let old = match database.get(&key) {
                        Some(Element::RedisString(s)) => Element::RedisString(s.clone()),
                        Some(_) => {
                            return Element::ErrorType(
                                "WRONGTYPE Operation against a key holding the wrong kind of value"
                                    .into(),
                            );
                        }
                        None => Element::Binary(Vec::new()),
                    };

                    database.insert(key, Element::RedisString(new_val));
                    old
                }
                Err(_) => Element::ErrorType(
                    "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
                ),
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for GETSET".into()),
        _ => Element::ErrorType("ERR malformed GETSET command".into()),
    }
}

/// `STRLEN key`
///
/// Devuelve la longitud del string asociado a `key`.
///
/// # Retorna
/// - `Integer(n)` con la longitud.
/// - `0` si la clave no existe.
pub fn handle_strlen(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a STRLEN with the arguments: {}",
        client_id, args
    )));

    match args {
        Element::List(items) if items.len() == 2 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k
            } else {
                return Element::ErrorType("ERR key must be a string".into());
            };

            match db.read() {
                Ok(database) => match database.get(key) {
                    Some(Element::RedisString(s)) => Element::Integer(s.len() as i32),
                    Some(_) => Element::ErrorType(
                        "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                    ),
                    None => Element::Integer(0),
                },
                Err(_) => Element::ErrorType(
                    "ERR no se pudo obtener acceso de lectura a la base de datos".into(),
                ),
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for STRLEN".into()),
        _ => Element::ErrorType("ERR malformed STRLEN command".into()),
    }
}

/// `MGET key [key ...]`
///
/// Recupera múltiples claves a la vez.
///
/// # Retorna
/// - `List` con cada valor o `nil` si no existe.
/// - Error si alguna clave no es string.
pub fn handle_mget(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a MGET with the arguments: {}",
        client_id, args
    )));

    match db.read() {
        Ok(database) => match args {
            Element::List(items) if items.len() >= 2 => {
                let mut out = Vec::with_capacity(items.len() - 1);
                for key_el in &items[1..] {
                    if let Element::RedisString(k) = key_el {
                        match database.get(k) {
                            Some(Element::RedisString(s)) => {
                                out.push(Element::RedisString(s.clone()))
                            }
                            Some(_) => out.push(Element::ErrorType("WRONGTYPE".into())),
                            None => out.push(Element::Binary(Vec::new())),
                        }
                    } else {
                        out.push(Element::ErrorType("ERR key must be a string".into()));
                    }
                }
                Element::List(out)
            }
            Element::List(_) => Element::ErrorType("ERR wrong number of args for MGET".into()),
            _ => Element::ErrorType("ERR malformed MGET command".into()),
        },
        Err(_) => {
            Element::ErrorType("ERR no se pudo obtener acceso de lectura a la base de datos".into())
        }
    }
}

/// `MSET key value [key value ...]`
///
/// Asigna múltiples pares clave/valor.
///
/// # Retorna
/// - `OK` si todos se asignaron correctamente.
/// - Error si alguna clave o valor no es string.
pub fn handle_mset(
    args: &Element,
    db: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a MSET with the arguments: {}",
        client_id, args
    )));

    match db.write() {
        Ok(mut database) => match args {
            Element::List(items) if items.len() >= 3 && items.len() % 2 == 1 => {
                let mut i = 1;
                while i + 1 < items.len() {
                    let key = if let Element::RedisString(k) = &items[i] {
                        k.clone()
                    } else {
                        return Element::ErrorType("ERR key must be a string".into());
                    };
                    if let Element::RedisString(v) = &items[i + 1] {
                        database.insert(key, Element::RedisString(v.clone()));
                    } else {
                        return Element::ErrorType("ERR value must be a string".into());
                    }
                    i += 2;
                }
                Element::RedisString("OK".into())
            }
            Element::List(_) => Element::ErrorType("ERR wrong number of args for MSET".into()),
            _ => Element::ErrorType("ERR malformed MSET command".into()),
        },
        Err(_) => Element::ErrorType(
            "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
        ),
    }
}
