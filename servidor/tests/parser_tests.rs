//! Tests unitarios del parser RESP → Element.
//!
//! Verifican el comportamiento correcto del parser ante distintos tipos de entradas RESP,
//! incluyendo casos válidos, nulos, anidados y fragmentados.

use common::element::Element;
use servidor::parser::parse_element;

/// Alimenta el parser con una entrada completa y verifica que:
/// - el `Element` es correctamente parseado,
/// - el buffer queda completamente consumido.
///
/// # Panics
/// Si ocurre un error de I/O o no se puede parsear el elemento.
fn feed_and_parse(input: &[u8]) -> Element {
    let mut buf = input.to_vec();
    let got = parse_element(&mut buf)
        .expect("I/O error")
        .expect("No Element parsed");
    assert!(buf.is_empty(), "Buffer not fully consumed: {:?}", buf);
    got
}

/// Verifica que un simple string RESP sea parseado correctamente.
#[test]
fn simple_string() {
    let e = feed_and_parse(b"+PONG\r\n");
    assert_eq!(e, Element::RedisString("PONG".into()));
}

/// Verifica el parsing de un mensaje de error RESP.
#[test]
fn error() {
    let e = feed_and_parse(b"-ERR unknown key\r\n");
    assert_eq!(e, Element::ErrorType("ERR unknown key".into()));
}

/// Verifica que un entero RESP se convierta correctamente a `Element::Integer`.
#[test]
fn integer() {
    let e = feed_and_parse(b":12345\r\n");
    assert_eq!(e, Element::Integer(12345));
}

/// Verifica el parsing de un string binario (bulk string).
#[test]
fn bulk_string() {
    let e = feed_and_parse(b"$5\r\nhello\r\n");
    assert_eq!(e, Element::RedisString("hello".into()));
}

/// Verifica que un bulk string nulo se represente como `Element::Binary(Vec::new())`.
#[test]
fn null_bulk() {
    let e = feed_and_parse(b"$-1\r\n");
    assert_eq!(e, Element::Binary(Vec::new()));
}

/// Verifica que un arreglo RESP plano se parsea correctamente como `Element::List`.
#[test]
fn array_of_two() {
    let raw = b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
    let e = feed_and_parse(raw);
    assert_eq!(
        e,
        Element::List(vec![
            Element::RedisString("foo".into()),
            Element::RedisString("bar".into()),
        ])
    );
}

/// Verifica el parsing correcto de un arreglo RESP anidado.
#[test]
fn nested_array() {
    let raw = b"*2\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n";
    let e = feed_and_parse(raw);
    assert_eq!(
        e,
        Element::List(vec![
            Element::List(vec![
                Element::RedisString("a".into()),
                Element::RedisString("b".into())
            ]),
            Element::RedisString("c".into()),
        ])
    );
}

/// Simula una fragmentación típica por TCP y verifica que el parser:
/// - no devuelva nada con la mitad,
/// - devuelva el `Element` correctamente cuando se completa.
#[test]
fn fragmentation() {
    let part1 = b"*2\r\n$3\r\nfo";
    let part2 = b"o\r\n$3\r\nbar\r\n";
    let mut buf = part1.to_vec();
    assert!(parse_element(&mut buf).unwrap().is_none());

    buf.extend_from_slice(part2);
    let e = parse_element(&mut buf).unwrap().unwrap();
    assert_eq!(
        e,
        Element::List(vec![
            Element::RedisString("foo".into()),
            Element::RedisString("bar".into()),
        ])
    );
    assert!(buf.is_empty());
}
