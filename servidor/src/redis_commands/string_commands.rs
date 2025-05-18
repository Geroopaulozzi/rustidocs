use std::sync::{Arc, Mutex, RwLock};
use common::element::Element;
use crate::infrastructure::Infrastructure;

pub fn handle_ping(args: &Element, _db: Arc<RwLock<Infrastructure>>) -> Element {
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

pub fn handle_set(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() == 3 => {
            if let (Element::RedisString(key), Element::RedisString(val)) =
                (&items[1], &items[2])
            {
                let mut database = db.write().unwrap();
                database.insert(key.clone(), Element::RedisString(val.clone()));
                Element::RedisString("OK".into())
            } else {
                Element::ErrorType("ERR argumentos SET deben ser strings".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for SET".into()),
        _ => Element::ErrorType("ERR malformed SET command".into()),
    }
}

pub fn handle_get(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                let database = db.read().unwrap();
                match database.get(key) {
                    Some(Element::RedisString(v)) => Element::RedisString(v.clone()),
                    Some(_) => Element::ErrorType("ERR value is not a string".into()),
                    None => Element::Binary(Vec::new()),
                }
            } else {
                Element::ErrorType("ERR argumento GET debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for GET".into()),
        _ => Element::ErrorType("ERR malformed GET command".into()),
    }
}

pub fn handle_del(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                let mut database = db.write().unwrap();
                let removed = database.del(key);
                Element::Integer(if removed { 1 } else { 0 })
            } else {
                Element::ErrorType("ERR argumento DEL debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for DEL".into()),
        _ => Element::ErrorType("ERR malformed DEL command".into()),
    }
}

/// GETSET key value
/// Asigna `value` a `key` y devuelve el valor anterior (o nil si no existía).
pub fn handle_getset(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() == 3 => {
            // Extraer key y new_value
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
            // Obtener old_value
            let mut database = db.write().unwrap();
            let old = match database.get(&key) {
                Some(Element::RedisString(s)) => Element::RedisString(s.clone()),
                Some(_) => {
                    return Element::ErrorType(
                        "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                    );
                }
                None => Element::Binary(Vec::new()), // nil
            };
            // Set nuevo
            database.insert(key, Element::RedisString(new_val));
            old
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for GETSET".into()),
        _ => Element::ErrorType("ERR malformed GETSET command".into()),
    }
}

/// STRLEN key
/// Devuelve la longitud del string almacenado en `key`, o 0 si no existe.
pub fn handle_strlen(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k
            } else {
                return Element::ErrorType("ERR key must be a string".into());
            };
            let database = db.read().unwrap();
            match database.get(key) {
                Some(Element::RedisString(s)) => Element::Integer(s.len() as i32),
                Some(_) => Element::ErrorType(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                ),
                None => Element::Integer(0),
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for STRLEN".into()),
        _ => Element::ErrorType("ERR malformed STRLEN command".into()),
    }
}

/// MGET key [key ...]
/// Devuelve una List con los valores de todas las claves (nil para inexistentes).
pub fn handle_mget(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    let database = db.read().unwrap();
    match args {
        Element::List(items) if items.len() >= 2 => {
            let mut out = Vec::with_capacity(items.len() - 1);
            for key_el in &items[1..] {
                if let Element::RedisString(k) = key_el {
                    match database.get(k) {
                        Some(Element::RedisString(s)) => out.push(Element::RedisString(s.clone())),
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
    }
}

/// MSET key value [key value ...]
/// Establece múltiples claves. Devuelve "OK" al final.
pub fn handle_mset(args: &Element, db: Arc<RwLock<Infrastructure>>) -> Element {
    let mut database = db.write().unwrap();
    match args {
        Element::List(items) if items.len() >= 3 && items.len() % 2 == 1 => {
            let mut i = 1;
            while i + 1 < items.len() {
                // key must be string
                let key = if let Element::RedisString(k) = &items[i] {
                    k.clone()
                } else {
                    return Element::ErrorType("ERR key must be a string".into());
                };
                // value must be string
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
    }
}
