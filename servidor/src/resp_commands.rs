use std::collections::HashMap;
use common::element::Element;

pub type CommandHandler = fn(&Element, &mut HashMap<String, String>) -> Element;

// Función para construir el hash de comandos
pub fn build_command_table() -> HashMap<String, CommandHandler> {
    let mut table: HashMap<String, CommandHandler> = HashMap::new();
    table.insert("PING".to_string(), handle_ping);
    table.insert("SET".to_string(), handle_set);
    table.insert("GET".to_string(), handle_get);
    table.insert("DEL".to_string(), handle_del);
    table
}

/// Handler para el comando SET
pub fn handle_set(args: &Element, db: &mut HashMap<String, String>) -> Element {
    match args {
        Element::List(items) if items.len() == 3 => {
            match (&items[1], &items[2]) {
                (Element::RedisString(clave), Element::RedisString(valor)) => {
                    db.insert(clave.clone(), valor.clone());
                    Element::RedisString("OK".into())
                }
                _ => Element::ErrorType("ERR argumentos SET deben ser strings".into()),
            }
        }
        Element::List(_) => Element::ErrorType("ERR cantidad inválida de argumentos para SET".into()),
        _ => Element::ErrorType("ERR comando mal formado".into()),
    }
}

/// Handler para el comando GET
pub fn handle_get(args: &Element, db: &mut HashMap<String, String>) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            match &items[1] {
                Element::RedisString(clave) => {
                    match db.get(clave) {
                        Some(valor) => Element::RedisString(valor.clone()),
                        None => Element::ErrorType("ERR clave no encontrada".into()),
                    }
                }
                _ => Element::ErrorType("ERR argumento GET debe ser string".into()),
            }
        }
        Element::List(_) => Element::ErrorType("ERR cantidad inválida de argumentos para GET".into()),
        _ => Element::ErrorType("ERR comando mal formado".into()),
    }
}

/// Handler para el comando DEL
pub fn handle_del(args: &Element, db: &mut HashMap<String, String>) -> Element {
    match args {
        Element::List(items) if items.len() == 2 => {
            match &items[1] {
                Element::RedisString(clave) => {
                    if db.remove(clave).is_some() {
                        Element::Integer(1)
                    } else {
                        Element::Integer(0)
                    }
                }
                _ => Element::ErrorType("ERR argumento DEL debe ser string".into()),
            }
        }
        Element::List(_) => Element::ErrorType("ERR cantidad inválida de argumentos para DEL".into()),
        _ => Element::ErrorType("ERR comando mal formado".into()),
    }
}

/// Handler para el comando PING
pub fn handle_ping(args: &Element, _db: &mut HashMap<String, String>) -> Element {
    match args {
        Element::List(items) => match items.len() {
            1 => Element::RedisString("PONG".to_string()),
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






#[cfg(test)]
mod tests {
    use super::*;
    use common::element::Element;

    #[test]
    fn test_handle_set_ok() {
        let args = Element::List(vec![
            Element::RedisString("SET".into()),
            Element::RedisString("key".into()),
            Element::RedisString("value".into()),
        ]);
        let mut db = HashMap::new();
        let result = handle_set(&args, &mut db);
        assert_eq!(result, Element::RedisString("OK".into()));
        assert_eq!(db.get("key"), Some(&"value".to_string()));
    }

    #[test]
    fn test_handle_set_invalid_args() {
        let args = Element::List(vec![
            Element::RedisString("SET".into()),
            Element::RedisString("key".into()),
        ]);
        let mut db = HashMap::new();
        let result = handle_set(&args, &mut db);
        assert!(matches!(result, Element::ErrorType(_)));
    }
    #[test]
    fn test_handle_get_found() {
        let args = Element::List(vec![
            Element::RedisString("GET".into()),
            Element::RedisString("key".into()),
        ]);
        let mut db = HashMap::new();
        db.insert("key".into(), "value".into());
        let result = handle_get(&args, &mut db);
        assert_eq!(result, Element::RedisString("value".into()));
    }

    #[test]
    fn test_handle_get_not_found() {
        let args = Element::List(vec![
            Element::RedisString("GET".into()),
            Element::RedisString("nonexistent".into()),
        ]);
        let mut db = HashMap::new();
        let result = handle_get(&args, &mut db);
        assert!(matches!(result, Element::ErrorType(_)));
    }
    #[test]
    fn test_handle_del_success() {
        let args = Element::List(vec![
            Element::RedisString("DEL".into()),
            Element::RedisString("key".into()),
        ]);
        let mut db = HashMap::new();
        db.insert("key".into(), "value".into());
        let result = handle_del(&args, &mut db);
        assert_eq!(result, Element::Integer(1));
    }

    #[test]
    fn test_handle_del_not_found() {
        let args = Element::List(vec![
            Element::RedisString("DEL".into()),
            Element::RedisString("missing".into()),
        ]);
        let mut db = HashMap::new();
        let result = handle_del(&args, &mut db);
        assert_eq!(result, Element::Integer(0));
    }
}