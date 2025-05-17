use common::element::Element;
use servidor::{
    infrastructure::Infrastructure,
    redis_commands::string_commands::*,
};
use std::collections::HashSet;


fn make_element(s: &str) -> Element {
    Element::RedisString(s.to_string())
}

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

    // GETSET
    #[test]
    fn test_handle_getset_new_key() {
        let args = Element::List(vec![
            make_element("GETSET"),
            make_element("foo"),
            make_element("bar"),
        ]);
        let mut db = Infrastructure::new();
        let res = handle_getset(&args, &mut db);
        // no existía → nil
        assert_eq!(res, Element::Binary(Vec::new()));
        // ahora foo == "bar"
        assert_eq!(db.get("foo"), Some(&Element::RedisString("bar".into())));
    }

    #[test]
    fn test_handle_getset_existing() {
        let args = Element::List(vec![
            make_element("GETSET"),
            make_element("foo"),
            make_element("baz"),
        ]);
        let mut db = Infrastructure::new();
        db.insert("foo".into(), Element::RedisString("old".into()));
        let res = handle_getset(&args, &mut db);
        // devuelve el valor anterior
        assert_eq!(res, Element::RedisString("old".into()));
        // y ahora es "baz"
        assert_eq!(db.get("foo"), Some(&Element::RedisString("baz".into())));
    }

    #[test]
    fn test_handle_getset_type_error() {
        let args = Element::List(vec![
            make_element("GETSET"),
            make_element("foo"),
            make_element("bar"),
        ]);
        let mut db = Infrastructure::new();
        // inserto un tipo distinto
        db.insert("foo".into(), Element::List(vec![make_element("x")]));
        let res = handle_getset(&args, &mut db);
        assert!(matches!(res, Element::ErrorType(_)));
    }

    // STRLEN
    #[test]
    fn test_handle_strlen_existing() {
        let args = Element::List(vec![
            make_element("STRLEN"),
            make_element("k"),
        ]);
        let mut db = Infrastructure::new();
        db.insert("k".into(), Element::RedisString("hello".into()));
        let res = handle_strlen(&args, &mut db);
        assert_eq!(res, Element::Integer(5));
    }

    #[test]
    fn test_handle_strlen_nonexistent() {
        let args = Element::List(vec![
            make_element("STRLEN"),
            make_element("x"),
        ]);
        let mut db = Infrastructure::new();
        let res = handle_strlen(&args, &mut db);
        assert_eq!(res, Element::Integer(0));
    }

    #[test]
    fn test_handle_strlen_type_error() {
        let args = Element::List(vec![
            make_element("STRLEN"),
            make_element("k"),
        ]);
        let mut db = Infrastructure::new();
        db.insert("k".into(), Element::Set(HashSet::new()));
        let res = handle_strlen(&args, &mut db);
        assert!(matches!(res, Element::ErrorType(_)));
    }

    // MGET
    #[test]
    fn test_handle_mget_mixed() {
        let args = Element::List(vec![
            make_element("MGET"),
            make_element("a"),
            make_element("b"),
            make_element("c"),
        ]);
        let mut db = Infrastructure::new();
        db.insert("a".into(), Element::RedisString("1".into()));
        db.insert("b".into(), Element::List(vec![])); // wrong type
        // c no existe
        let res = handle_mget(&args, &mut db);
        if let Element::List(v) = res {
            assert_eq!(v.len(), 3);
            assert_eq!(v[0], Element::RedisString("1".into()));
            assert!(matches!(v[1], Element::ErrorType(_)));
            assert_eq!(v[2], Element::Binary(Vec::new()));
        } else {
            panic!("Expected List");
        }
    }

    #[test]
    fn test_handle_mget_invalid_key_arg() {
        let args = Element::List(vec![
            make_element("MGET"),
            Element::Integer(5), // bad key
        ]);
        let mut db = Infrastructure::new();
        let res = handle_mget(&args, &mut db);
        // devuelve un ErrorType en la posición
        if let Element::List(v) = res {
            assert!(matches!(v[0], Element::ErrorType(_)));
        } else {
            panic!("Expected List");
        }
    }

    // MSET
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
        assert_eq!(res, Element::RedisString("OK".into()));
        assert_eq!(db.get("x"), Some(&Element::RedisString("1".into())));
        assert_eq!(db.get("y"), Some(&Element::RedisString("2".into())));
    }

    #[test]
    fn test_handle_mset_invalid_length() {
        let args = Element::List(vec![
            make_element("MSET"),
            make_element("x"),
        ]);
        let mut db = Infrastructure::new();
        let res = handle_mset(&args, &mut db);
        assert!(matches!(res, Element::ErrorType(_)));
    }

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
