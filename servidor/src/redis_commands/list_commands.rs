use crate::infrastructure::Infrastructure;
use common::element::Element;
use std::sync::{Arc, RwLock};

pub fn handle_lpush(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() >= 2 => {
            let key = if let Element::RedisString(k) = &items[1] {
                k
            } else {
                return Element::ErrorType("ERR key debe ser string".into());
            };
            let vals: Vec<Element> = items[2..].to_vec();
            let mut database = infra.write().unwrap();
            let new_len = database.lpush(key, &vals);
            Element::Integer(new_len as i32)
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LPUSH".into()),
        _ => Element::ErrorType("ERR malformed LPUSH command".into()),
    }
}

pub fn handle_lpop(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            if let Element::RedisString(key) = &items[1] {
                let mut database = infra.write().unwrap();
                database
                    .lpop(key)
                    .unwrap_or_else(|| Element::Binary(Vec::new()))
            } else {
                Element::ErrorType("ERR key debe ser string".into())
            }
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LPOP".into()),
        _ => Element::ErrorType("ERR malformed LPOP command".into()),
    }
}

pub fn handle_lrange(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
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
            let database = infra.read().unwrap();
            let slice = database.lrange(key, start, stop);
            Element::List(slice)
        }
        Element::List(_) => Element::ErrorType("ERR wrong number of args for LRANGE".into()),
        _ => Element::ErrorType("ERR malformed LRANGE command".into()),
    }
}
