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