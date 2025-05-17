use common::element::Element;
use servidor::{
    infrastructure::Infrastructure,
    redis_commands::string_commands::{handle_del, handle_get, handle_set},
};

#[test]
fn test_handle_set_ok() {
    let args = Element::List(vec![
        Element::RedisString("SET".into()),
        Element::RedisString("key".into()),
        Element::RedisString("value".into()),
    ]);
    let mut db = Infrastructure::new();
    let result = handle_set(&args, &mut db);
    assert_eq!(result, Element::RedisString("OK".into()));

    match db.get("key") {
        Some(Element::RedisString(v)) => assert_eq!(v, "value"),
        other => panic!("Esperaba RedisString(\"value\"), obtuve {:?}", other),
    }
}

#[test]
fn test_handle_set_invalid_args() {
    let args = Element::List(vec![
        Element::RedisString("SET".into()),
        Element::RedisString("key".into()),
    ]);
    let mut db = Infrastructure::new();
    let result = handle_set(&args, &mut db);
    assert!(matches!(result, Element::ErrorType(_)));
}

#[test]
fn test_handle_get_found() {
    let args = Element::List(vec![
        Element::RedisString("GET".into()),
        Element::RedisString("key".into()),
    ]);
    let mut db = Infrastructure::new();
    db.insert("key".into(), Element::RedisString("value".into()));

    let result = handle_get(&args, &mut db);
    assert_eq!(result, Element::RedisString("value".into()));
}

#[test]
fn test_handle_get_not_found() {
    let args = Element::List(vec![
        Element::RedisString("GET".into()),
        Element::RedisString("nonexistent".into()),
    ]);
    let mut db = Infrastructure::new();
    let result = handle_get(&args, &mut db);
    assert_eq!(result, Element::Binary(Vec::new()));
}

#[test]
fn test_handle_del_success() {
    let args = Element::List(vec![
        Element::RedisString("DEL".into()),
        Element::RedisString("key".into()),
    ]);
    let mut db = Infrastructure::new();
    db.insert("key".into(), Element::RedisString("value".into()));

    let result = handle_del(&args, &mut db);
    assert_eq!(result, Element::Integer(1));
}

#[test]
fn test_handle_del_not_found() {
    let args = Element::List(vec![
        Element::RedisString("DEL".into()),
        Element::RedisString("missing".into()),
    ]);
    let mut db = Infrastructure::new();
    let result = handle_del(&args, &mut db);
    assert_eq!(result, Element::Integer(0));
}
