use std::collections::HashMap;
use common::element::Element;
use crate::infrastructure::Infrastructure;

/// Firma común de todos los handlers:
/// reciben la lista de argumentos como `&Element::List(...)`
/// y la referencia mutable a la BD en memoria.
pub type CommandHandler = fn(&Element, &mut Infrastructure) -> Element;

/// Construye la tabla comando → función
pub fn build_command_table() -> HashMap<String, CommandHandler> {
    let mut table = HashMap::new();
    table.insert("PING".to_string(),  handle_ping as CommandHandler);
    table.insert("SET".to_string(),   handle_set  as CommandHandler);
    table.insert("GET".to_string(),   handle_get  as CommandHandler);
    table.insert("DEL".to_string(),   handle_del  as CommandHandler);
    table.insert("LPUSH".to_string(), handle_lpush as CommandHandler);
    table.insert("LPOP".to_string(),  handle_lpop  as CommandHandler);
    table.insert("LRANGE".to_string(),handle_lrange as CommandHandler);
    table
}

pub fn handle_ping(args: &Element, _db: &mut Infrastructure) -> Element {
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

pub fn handle_set(args: &Element, db: &mut Infrastructure) -> Element {
    match args {
        Element::List(items) if items.len() == 3 => {
            if let (Element::RedisString(key), Element::RedisString(val)) =
                (&items[1], &items[2])
            {
                db.insert(key.clone(), Element::RedisString(val.clone()));
                Element::RedisString("OK".into())
            } else {
                Element::ErrorType("ERR argumentos SET deben ser strings".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for SET".into()),
        _ => Element::ErrorType("ERR malformed SET command".into()),
    }
}

pub fn handle_get(args: &Element, db: &mut Infrastructure) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                match db.get(key) {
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

pub fn handle_del(args: &Element, db: &mut Infrastructure) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                let removed = db.del(key);
                Element::Integer(if removed { 1 } else { 0 })
            } else {
                Element::ErrorType("ERR argumento DEL debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for DEL".into()),
        _ => Element::ErrorType("ERR malformed DEL command".into()),
    }
}

// --- Handlers de listas ---

pub fn handle_lpush(args: &Element, infra: &mut Infrastructure) -> Element {
    match args {
        Element::List(items) if items.len() >= 2 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k
            } else {
                return Element::ErrorType("ERR key debe ser string".into());
            };
            let vals: Vec<Element> = items[2..].iter().cloned().collect();
            let new_len = infra.lpush(key, &vals);
            Element::Integer(new_len as i32)
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LPUSH".into()),
        _ => Element::ErrorType("ERR malformed LPUSH command".into()),
    }
}

pub fn handle_lpop(args: &Element, infra: &mut Infrastructure) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                match infra.lpop(key) {
                    Some(elem) => elem,
                    None => Element::Binary(Vec::new()),
                }
            } else {
                Element::ErrorType("ERR key debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LPOP".into()),
        _ => Element::ErrorType("ERR malformed LPOP command".into()),
    }
}

pub fn handle_lrange(args: &Element, infra: &mut Infrastructure) -> Element {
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
            let slice = infra.lrange(key, start, stop);
            Element::List(slice)
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LRANGE".into()),
        _ => Element::ErrorType("ERR malformed LRANGE command".into()),
    }
}