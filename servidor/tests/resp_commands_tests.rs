//! Tests unitarios de los comandos de tipo string:
//!
//! - `SET`, `GET`, `DEL`
//! - `GETSET`, `STRLEN`
//! - `MGET`, `MSET`
//!
//! Verifican funcionamiento correcto, errores de tipo, claves inexistentes y validación de argumentos.

use common::element::Element;
use servidor::{infrastructure::Infrastructure, redis_commands::string_commands::*};
use std::collections::HashSet;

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
    let mut db = Infrastructure::new();
    let result = handle_set(&args, &mut db);
    assert_eq!(result, Element::RedisString("OK".into()));
    assert_eq!(db.get("key"), Some(&make_element("value")));
}

/// Error por argumentos insuficientes.
#[test]
fn test_handle_set_invalid_args() {
    let args = Element::List(vec![make_element("SET"), make_element("key")]);
    let mut db = Infrastructure::new();
    let result = handle_set(&args, &mut db);
    assert!(matches!(result, Element::ErrorType(_)));
}

//
// GET
//

/// `GET` retorna el valor si la clave existe y es string.
#[test]
fn test_handle_get_found() {
    let args = Element::List(vec![make_element("GET"), make_element("key")]);
    let mut db = Infrastructure::new();
    db.insert("key".into(), make_element("value"));
    let result = handle_get(&args, &mut db);
    assert_eq!(result, make_element("value"));
}

/// Si la clave no existe, `GET` retorna nil (Binary vacío).
#[test]
fn test_handle_get_not_found() {
    let args = Element::List(vec![make_element("GET"), make_element("nonexistent")]);
    let mut db = Infrastructure::new();
    let result = handle_get(&args, &mut db);
    assert_eq!(result, Element::Binary(Vec::new()));
}

//
// DEL
//

/// Elimina una clave existente.
#[test]
fn test_handle_del_success() {
    let args = Element::List(vec![make_element("DEL"), make_element("key")]);
    let mut db = Infrastructure::new();
    db.insert("key".into(), make_element("value"));
    let result = handle_del(&args, &mut db);
    assert_eq!(result, Element::Integer(1));
}

/// No elimina si la clave no existe.
#[test]
fn test_handle_del_not_found() {
    let args = Element::List(vec![make_element("DEL"), make_element("missing")]);
    let mut db = Infrastructure::new();
    let result = handle_del(&args, &mut db);
    assert_eq!(result, Element::Integer(0));
}

//
// GETSET
//

/// Almacena un nuevo valor y retorna nil si la clave no existía.
#[test]
fn test_handle_getset_new_key() {
    let args = Element::List(vec![make_element("GETSET"), make_element("foo"), make_element("bar")]);
    let mut db = Infrastructure::new();
    let res = handle_getset(&args, &mut db);
    assert_eq!(res, Element::Binary(Vec::new()));
    assert_eq!(db.get("foo"), Some(&make_element("bar")));
}

/// Retorna el valor anterior si existía.
#[test]
fn test_handle_getset_existing() {
    let args = Element::List(vec![make_element("GETSET"), make_element("foo"), make_element("baz")]);
    let mut db = Infrastructure::new();
    db.insert("foo".into(), make_element("old"));
    let res = handle_getset(&args, &mut db);
    assert_eq!(res, make_element("old"));
    assert_eq!(db.get("foo"), Some(&make_element("baz")));
}

/// Falla si la clave tenía un tipo incorrecto.
#[test]
fn test_handle_getset_type_error() {
    let args = Element::List(vec![make_element("GETSET"), make_element("foo"), make_element("bar")]);
    let mut db = Infrastructure::new();
    db.insert("foo".into(), Element::List(vec![make_element("x")]));
    let res = handle_getset(&args, &mut db);
    assert!(matches!(res, Element::ErrorType(_)));
}

//
// STRLEN
//

/// Retorna longitud de un string válido.
#[test]
fn test_handle_strlen_existing() {
    let args = Element::List(vec![make_element("STRLEN"), make_element("k")]);
    let mut db = Infrastructure::new();
    db.insert("k".into(), make_element("hello"));
    let res = handle_strlen(&args, &mut db);
    assert_eq!(res, Element::Integer(5));
}

/// Retorna 0 si la clave no existe.
#[test]
fn test_handle_strlen_nonexistent() {
    let args = Element::List(vec![make_element("STRLEN"), make_element("x")]);
    let mut db = Infrastructure::new();
    let res = handle_strlen(&args, &mut db);
    assert_eq!(res, Element::Integer(0));
}

/// Falla si el tipo no es string.
#[test]
fn test_handle_strlen_type_error() {
    let args = Element::List(vec![make_element("STRLEN"), make_element("k")]);
    let mut db = Infrastructure::new();
    db.insert("k".into(), Element::Set(HashSet::new()));
    let res = handle_strlen(&args, &mut db);
    assert!(matches!(res, Element::ErrorType(_)));
}

//
// MGET
//

/// Devuelve una lista con mezcla de valores correctos, errores y nulos.
#[test]
fn test_handle_mget_mixed() {
    let args = Element::List(vec![make_element("MGET"), make_element("a"), make_element("b"), make_element("c")]);
    let mut db = Infrastructure::new();
    db.insert("a".into(), make_element("1"));
    db.insert("b".into(), Element::List(vec![]));
    let res = handle_mget(&args, &mut db);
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
    let args = Element::List(vec![make_element("MGET"), Element::Integer(5)]);
    let mut db = Infrastructure::new();
    let res = handle_mget(&args, &mut db);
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
    let mut db = Infrastructure::new();
    let res = handle_mset(&args, &mut db);
    assert_eq!(res, make_element("OK"));
    assert_eq!(db.get("x"), Some(&make_element("1")));
    assert_eq!(db.get("y"), Some(&make_element("2")));
}

/// Falla si no hay cantidad par de argumentos.
#[test]
fn test_handle_mset_invalid_length() {
    let args = Element::List(vec![make_element("MSET"), make_element("x")]);
    let mut db = Infrastructure::new();
    let res = handle_mset(&args, &mut db);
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
    let mut db = Infrastructure::new();
    let res = handle_mset(&args, &mut db);
    assert!(matches!(res, Element::ErrorType(_)));
}
