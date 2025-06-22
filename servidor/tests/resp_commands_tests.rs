//! Tests unitarios de los comandos de tipo string:
//!
//! - `SET`, `GET`, `DEL`
//! - `GETSET`, `STRLEN`
//! - `MGET`, `MSET`
//!
//! Verifican funcionamiento correcto, errores de tipo, claves inexistentes y validación de argumentos.

use common::element::Element;
use servidor::server_logger::ServerLogger;
use servidor::{infrastructure::Infrastructure, redis_commands::string_commands::*};
use std::collections::HashSet;
use std::sync::{Arc, RwLock};

fn make_element(s: &str) -> Element {
    Element::RedisString(s.to_string())
}

//
// SET
//

/// Verifica que `SET` almacene correctamente una clave y retorne "OK".
#[test]
fn test_handle_set_ok() {
    let args = Element::List(vec![
        make_element("SET"),
        make_element("key"),
        make_element("value"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let result = handle_set(&args, db.clone(), logger_sender, 20);
    assert_eq!(result, Element::RedisString("OK".into()));
    let database = db.read().unwrap();
    match database.get("key") {
        Some(Element::RedisString(v)) => assert_eq!(v, "value"),
        other => panic!("Esperaba RedisString(\"value\"), obtuve {:?}", other),
    }
}

/// Error por argumentos insuficientes.
#[test]
fn test_handle_set_invalid_args() {
    let args = Element::List(vec![
        Element::RedisString("SET".into()),
        Element::RedisString("key".into()),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let result = handle_set(&args, db.clone(), logger_sender, 20);
    assert!(matches!(result, Element::ErrorType(_)));
}

//
// GET
//

/// `GET` retorna el valor si la clave existe y es string.
#[test]
fn test_handle_get_found() {
    let args = Element::List(vec![
        Element::RedisString("GET".into()),
        Element::RedisString("key".into()),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    {
        let mut database = db.write().unwrap();
        database.insert("key".into(), Element::RedisString("value".into()));
    }
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let result = handle_get(&args, db, logger_sender, 20);
    assert_eq!(result, Element::RedisString("value".into()));
}

/// Si la clave no existe, `GET` retorna nil (Binary vacío).
#[test]
fn test_handle_get_not_found() {
    let args = Element::List(vec![
        Element::RedisString("GET".into()),
        Element::RedisString("nonexistent".into()),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let result = handle_get(&args, db, logger_sender, 20);
    assert_eq!(result, Element::Binary(Vec::new()));
}

//
// DEL
//

/// Elimina una clave existente.
#[test]
fn test_handle_del_success() {
    let args = Element::List(vec![
        Element::RedisString("DEL".into()),
        Element::RedisString("key".into()),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let db_clone = db.clone();
    {
        let mut database = db_clone.write().unwrap();
        database.insert("key".into(), Element::RedisString("value".into()));
    }
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let result = handle_del(&args, db, logger_sender, 20);
    assert_eq!(result, Element::Integer(1));
}

/// No elimina si la clave no existe.
#[test]
fn test_handle_del_not_found() {
    let args = Element::List(vec![
        Element::RedisString("DEL".into()),
        Element::RedisString("missing".into()),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let result = handle_del(&args, db, logger_sender, 20);
    assert_eq!(result, Element::Integer(0));
}

//
// GETSET
//

/// Almacena un nuevo valor y retorna nil si la clave no existía.
#[test]
fn test_handle_getset_new_key() {
    let args = Element::List(vec![
        make_element("GETSET"),
        make_element("foo"),
        make_element("bar"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let db_clone = db.clone();
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_getset(&args, db, logger_sender, 20);
    // no existía → nil
    assert_eq!(res, Element::Binary(Vec::new()));
    // ahora foo == "bar"
    let database_lock = db_clone.read().unwrap();
    assert_eq!(
        database_lock.get("foo"),
        Some(&Element::RedisString("bar".into()))
    );
}

/// Retorna el valor anterior si existía.
#[test]
fn test_handle_getset_existing() {
    let args = Element::List(vec![
        make_element("GETSET"),
        make_element("foo"),
        make_element("baz"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let db_clone = db.clone();
    {
        let mut db_lock = db_clone.write().unwrap();
        db_lock.insert("foo".into(), Element::RedisString("old".into()));
    }
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_getset(&args, db, logger_sender, 20);
    // devuelve el valor anterior
    assert_eq!(res, Element::RedisString("old".into()));
    // y ahora es "baz"
    let db_lock = db_clone.read().unwrap();
    assert_eq!(
        db_lock.get("foo"),
        Some(&Element::RedisString("baz".into()))
    );
}

/// Falla si la clave tenía un tipo incorrecto.
#[test]
fn test_handle_getset_type_error() {
    let args = Element::List(vec![
        make_element("GETSET"),
        make_element("foo"),
        make_element("bar"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    // inserto un tipo distinto
    {
        let mut lock = db.write().unwrap();
        lock.insert("foo".into(), Element::List(vec![make_element("x")]));
    }
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_getset(&args, db, logger_sender, 20);
    assert!(matches!(res, Element::ErrorType(_)));
}

//
// STRLEN
//

/// Retorna longitud de un string válido.
#[test]
fn test_handle_strlen_existing() {
    let args = Element::List(vec![make_element("STRLEN"), make_element("k")]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    {
        let mut lock = db.write().unwrap();
        lock.insert("k".into(), Element::RedisString("hello".into()));
    }
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_strlen(&args, db, logger_sender, 20);
    assert_eq!(res, Element::Integer(5));
}

/// Retorna 0 si la clave no existe.
#[test]
fn test_handle_strlen_nonexistent() {
    let args = Element::List(vec![make_element("STRLEN"), make_element("x")]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_strlen(&args, db, logger_sender, 20);
    assert_eq!(res, Element::Integer(0));
}

/// Falla si el tipo no es string.
#[test]
fn test_handle_strlen_type_error() {
    let args = Element::List(vec![make_element("STRLEN"), make_element("k")]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    {
        let mut lock = db.write().unwrap();
        lock.insert("k".into(), Element::Set(HashSet::new()));
    }
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_strlen(&args, db, logger_sender, 20);
    assert!(matches!(res, Element::ErrorType(_)));
}

//
// MGET
//

/// Devuelve una lista con mezcla de valores correctos, errores y nulos.
#[test]
fn test_handle_mget_mixed() {
    let args = Element::List(vec![
        make_element("MGET"),
        make_element("a"),
        make_element("b"),
        make_element("c"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    {
        let mut lock = db.write().unwrap();
        lock.insert("a".into(), Element::RedisString("1".into()));
        lock.insert("b".into(), Element::List(vec![])); // wrong type
    }
    // c no existe
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_mget(&args, db, logger_sender, 20);
    if let Element::List(v) = res {
        assert_eq!(v.len(), 3);
        assert_eq!(v[0], make_element("1"));
        assert!(matches!(v[1], Element::ErrorType(_)));
        assert_eq!(v[2], Element::Binary(Vec::new()));
    } else {
        panic!("Expected List");
    }
}

/// Si un argumento de clave no es string, retorna ErrorType en su lugar.
#[test]
fn test_handle_mget_invalid_key_arg() {
    let args = Element::List(vec![
        make_element("MGET"),
        Element::Integer(5), // bad key
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_mget(&args, db, logger_sender, 20);
    // devuelve un ErrorType en la posición
    if let Element::List(v) = res {
        assert!(matches!(v[0], Element::ErrorType(_)));
    } else {
        panic!("Expected List");
    }
}

//
// MSET
//

/// Almacena múltiples pares clave/valor.
#[test]
fn test_handle_mset_ok() {
    let args = Element::List(vec![
        make_element("MSET"),
        make_element("x"),
        make_element("1"),
        make_element("y"),
        make_element("2"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let database = db.clone();
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_mset(&args, db, logger_sender, 20);
    assert_eq!(res, Element::RedisString("OK".into()));
    let lock = database.read().unwrap();
    assert_eq!(lock.get("x"), Some(&Element::RedisString("1".into())));
    assert_eq!(lock.get("y"), Some(&Element::RedisString("2".into())));
}

/// Falla si no hay cantidad par de argumentos.
#[test]
fn test_handle_mset_invalid_length() {
    let args = Element::List(vec![make_element("MSET"), make_element("x")]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_mset(&args, db, logger_sender, 20);
    assert!(matches!(res, Element::ErrorType(_)));
}

/// Falla si algún valor no es string.
#[test]
fn test_handle_mset_type_error() {
    let args = Element::List(vec![
        make_element("MSET"),
        make_element("x"),
        Element::Integer(10),
        make_element("y"),
        make_element("z"),
    ]);
    let db = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_mset(&args, db, logger_sender, 20);
    assert!(matches!(res, Element::ErrorType(_)));
}
