//! Implementación de comandos de conjunto (`SET`) de Redis en Rust.
//!
//! Soporta operaciones como `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SUNION`, `SINTER`, `SDIFF`, y `SPOP`.

use crate::infrastructure::Infrastructure;
use crate::server_logger::Event;
use common::element::Element;
use rand::prelude::*;
use rand::seq::IteratorRandom;
use std::collections::HashSet;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

/// `SADD key member [member ...]`
///
/// Agrega uno o más miembros a un conjunto. Si la clave no existe, se crea.
///
/// # Retorna
/// `Integer(n)` con la cantidad de elementos realmente agregados.
pub fn handle_sadd(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SADD with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() >= 3 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SADD".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SADD command".into());
    };

    let key = if let Element::RedisString(k) = &items[1] {
        k.clone()
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    match infra.write() {
        Ok(mut database) => {
            let mut set = match database.get(&key) {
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

            database.insert(key, Element::Set(set));
            Element::Integer(added)
        }
        Err(_) => Element::ErrorType(
            "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
        ),
    }
}

/// `SREM key member [member ...]`
///
/// Elimina uno o más miembros de un conjunto.
///
/// # Retorna
/// `Integer(n)` con la cantidad de elementos eliminados.
pub fn handle_srem(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SREM with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() >= 3 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SREM".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SREM command".into());
    };

    let key = if let Element::RedisString(k) = &items[1] {
        k.clone()
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    let mut removed = 0;

    match infra.write() {
        Ok(mut database) => {
            if let Some(existing) = database.get(&key) {
                match existing {
                    Element::Set(old_set) => {
                        let mut set = old_set.clone();
                        for member in &items[2..] {
                            if set.remove(member) {
                                removed += 1;
                            }
                        }
                        database.insert(key, Element::Set(set));
                    }
                    _ => {
                        return Element::ErrorType(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        );
                    }
                }
            }
            Element::Integer(removed)
        }
        Err(_) => Element::ErrorType(
            "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
        ),
    }
}

/// `SMEMBERS key`
///
/// Devuelve todos los miembros del conjunto asociado a la clave.
///
/// # Retorna
/// `Element::Set` con los miembros, o set vacío si no existe.
pub fn handle_smembers(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SMEMBERS with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() == 2 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SMEMBERS".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SMEMBERS command".into());
    };

    let key = if let Element::RedisString(k) = &items[1] {
        k
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    match infra.read() {
        Ok(database) => match database.get(key) {
            Some(Element::Set(set)) => Element::Set(set.clone()),
            Some(_) => Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            ),
            None => Element::Set(HashSet::new()),
        },
        Err(_) => {
            Element::ErrorType("ERR no se pudo obtener acceso de lectura a la base de datos".into())
        }
    }
}

/// `SISMEMBER key member`
///
/// Verifica si un valor es miembro de un conjunto.
///
/// # Retorna
/// `Integer(1)` si pertenece, `Integer(0)` si no.
pub fn handle_sismember(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SISMEMBER with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() == 3 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SISMEMBER".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SISMEMBER command".into());
    };

    let key = if let Element::RedisString(k) = &items[1] {
        k
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    let member = &items[2];

    match infra.read() {
        Ok(database) => match database.get(key) {
            Some(Element::Set(set)) => {
                if set.contains(member) {
                    Element::Integer(1)
                } else {
                    Element::Integer(0)
                }
            }
            Some(_) => Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            ),
            None => Element::Integer(0),
        },
        Err(_) => {
            Element::ErrorType("ERR no se pudo obtener acceso de lectura a la base de datos".into())
        }
    }
}

/// `SCARD key`
///
/// Devuelve la cantidad de elementos en el conjunto.
///
/// # Retorna
/// `Integer(n)` o `0` si la clave no existe.
pub fn handle_scard(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SCARD with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() == 2 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SCARD".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SCARD command".into());
    };

    let key = if let Element::RedisString(k) = &items[1] {
        k
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    match infra.read() {
        Ok(database) => match database.get(key) {
            Some(Element::Set(set)) => Element::Integer(set.len() as i32),
            Some(_) => Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            ),
            None => Element::Integer(0),
        },
        Err(_) => {
            Element::ErrorType("ERR no se pudo obtener acceso de lectura a la base de datos".into())
        }
    }
}

/// `SUNION key [key ...]`
///
/// Calcula la unión de múltiples conjuntos.
///
/// # Retorna
/// `Element::Set` con la unión de todos los conjuntos.
pub fn handle_sunion(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SUNION with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() >= 2 {
            &v[1..]
        } else {
            return Element::ErrorType("ERR wrong number of args for SUNION".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SUNION command".into());
    };

    let mut result = HashSet::new();

    match infra.read() {
        Ok(db) => {
            for key_el in items {
                if let Element::RedisString(key) = key_el {
                    if let Some(Element::Set(set)) = db.get(key) {
                        for member in set {
                            result.insert(member.clone());
                        }
                    }
                    // Si existe y no es set, se ignora silenciosamente (como Redis)
                    // Si no existe, también se ignora
                } else {
                    return Element::ErrorType("ERR key must be a string".into());
                }
            }
            Element::Set(result)
        }
        Err(_) => {
            Element::ErrorType("ERR no se pudo obtener acceso de lectura a la base de datos".into())
        }
    }
}

/// `SINTER key [key ...]`
///
/// Calcula la intersección de múltiples conjuntos.
///
/// # Retorna
/// `Element::Set` con los elementos comunes.
pub fn handle_sinter(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SINTER with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() >= 2 {
            &v[1..]
        } else {
            return Element::ErrorType("ERR wrong number of args for SINTER".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SINTER command".into());
    };

    let mut iter = items.iter();

    let db = match infra.read() {
        Ok(db) => db,
        Err(_) => {
            return Element::ErrorType(
                "ERR no se pudo obtener acceso de lectura a la base de datos".into(),
            );
        }
    };

    let first = if let Some(Element::RedisString(k)) = iter.next() {
        match db.get(k) {
            Some(Element::Set(set)) => set.clone(),
            Some(_) => return Element::ErrorType("WRONGTYPE".into()),
            None => HashSet::new(),
        }
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    let result = iter.fold(first, |acc, key_el| {
        if let Element::RedisString(k) = key_el {
            if let Some(Element::Set(set)) = db.get(k) {
                acc.intersection(set).cloned().collect()
            } else {
                HashSet::new()
            }
        } else {
            HashSet::new()
        }
    });

    Element::Set(result)
}

/// `SDIFF key [key ...]`
///
/// Calcula la diferencia entre conjuntos: elementos del primero que no están en los demás.
///
/// # Retorna
/// `Element::Set` con la diferencia resultante.
pub fn handle_sdiff(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SDIFF with the arguments: {}",
        client_id, args
    )));

    let items = if let Element::List(v) = args {
        if v.len() >= 2 {
            &v[1..]
        } else {
            return Element::ErrorType("ERR wrong number of args for SDIFF".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SDIFF command".into());
    };

    let mut iter = items.iter();

    let database = match infra.read() {
        Ok(db) => db,
        Err(_) => {
            return Element::ErrorType(
                "ERR no se pudo obtener acceso de lectura a la base de datos".into(),
            );
        }
    };

    let first = if let Some(Element::RedisString(k)) = iter.next() {
        match database.get(k) {
            Some(Element::Set(set)) => set.clone(),
            Some(_) => return Element::ErrorType("WRONGTYPE".into()),
            None => HashSet::new(),
        }
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    let result = iter.fold(first, |acc, key_el| {
        if let Element::RedisString(k) = key_el {
            if let Some(Element::Set(set)) = database.get(k) {
                acc.difference(set).cloned().collect()
            } else {
                acc
            }
        } else {
            acc
        }
    });

    Element::Set(result)
}

/// `SPOP key [count]`
///
/// Extrae (y elimina) uno o más elementos aleatorios del conjunto.
///
/// # Retorna
/// - Un único `Element` si `count = 1`.
/// - `Element::List` si `count > 1`.
/// - `Element::Set(HashSet::new())` si no hay elementos.
pub fn handle_spop(
    args: &Element,
    infra: Arc<RwLock<Infrastructure>>,
    logger: Sender<Event>,
    client_id: usize,
) -> Element {
    _ = logger.send(Event::Information(format!(
        "Client: {} sent a SPOP with the arguments: {}",
        client_id, args
    )));

    let v = if let Element::List(v) = args {
        v
    } else {
        return Element::ErrorType("ERR malformed SPOP command".into());
    };

    if v.len() < 2 || v.len() > 3 {
        return Element::ErrorType("ERR wrong number of args for SPOP".into());
    }

    let key = if let Element::RedisString(k) = &v[1] {
        k.clone()
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };

    let count = if v.len() == 2 {
        1
    } else {
        match &v[2] {
            Element::Integer(n) if *n > 0 => *n as usize,
            Element::Integer(_) => 0,
            _ => return Element::ErrorType("ERR count must be an integer".into()),
        }
    };

    let mut database = match infra.write() {
        Ok(db) => db,
        Err(_) => {
            return Element::ErrorType(
                "ERR no se pudo obtener acceso de escritura a la base de datos".into(),
            );
        }
    };

    let mut set = match database.get(&key) {
        Some(Element::Set(s)) if !s.is_empty() => s.clone(),
        Some(Element::Set(_)) | None => return Element::Set(HashSet::new()),
        Some(_) => {
            return Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            );
        }
    };

    let mut rng = thread_rng();
    let mut removed = Vec::new();
    for _ in 0..count {
        if let Some(elem) = set.iter().cloned().choose(&mut rng) {
            set.remove(&elem);
            removed.push(elem);
        } else {
            break;
        }
    }

    if set.is_empty() {
        database.del(&key);
    } else {
        database.insert(key.clone(), Element::Set(set));
    }

    match removed.len() {
        0 => Element::Set(HashSet::new()),
        1 => removed
            .into_iter()
            .next()
            .unwrap_or(Element::Set(HashSet::new())),
        _ => Element::List(removed),
    }
}
