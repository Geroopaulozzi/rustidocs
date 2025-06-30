//! Tests de serialización RESP para elementos Redis.
//!
//! Cada test verifica que el resultado de `serialize_element` para un tipo de `Element`
//! coincida exactamente con la representación esperada en el protocolo RESP.

use common::element::Element;
use common::serializer::serialize_element;

/// Serializa un RedisString como RESP Simple String.
#[test]
fn test_serialize_string() {
    let el = Element::RedisString("hello".to_string());
    assert_eq!(serialize_element(&el), "+hello\r\n");
}

/// Serializa un número como RESP Integer.
#[test]
fn test_serialize_integer() {
    let el = Element::Integer(42);
    assert_eq!(serialize_element(&el), ":42\r\n");
}

/// Serializa un error como RESP Error.
#[test]
fn test_serialize_error() {
    let el = Element::ErrorType("ERR something went wrong".to_string());
    assert_eq!(serialize_element(&el), "-ERR something went wrong\r\n");
}

/// Serializa un binario como RESP Bulk String.
#[test]
fn test_serialize_binary() {
    let el = Element::Binary(b"hola".to_vec());
    assert_eq!(serialize_element(&el), "$4\r\nhola\r\n");
}

/// Serializa una lista de elementos como RESP Array.
#[test]
fn test_serialize_list() {
    let el = Element::List(vec![
        Element::RedisString("SET".to_string()),
        Element::RedisString("foo".to_string()),
        Element::Integer(100),
    ]);
    assert_eq!(serialize_element(&el), "*3\r\n+SET\r\n+foo\r\n:100\r\n");
}

/// Serializa una lista anidada como RESP Array de Arrays.
#[test]
fn test_serialize_nested_list() {
    let el = Element::List(vec![
        Element::RedisString("MULTI".to_string()),
        Element::List(vec![
            Element::RedisString("SET".to_string()),
            Element::RedisString("a".to_string()),
            Element::Integer(1),
        ]),
    ]);
    assert_eq!(
        serialize_element(&el),
        "*2\r\n+MULTI\r\n*3\r\n+SET\r\n+a\r\n:1\r\n"
    );
}
