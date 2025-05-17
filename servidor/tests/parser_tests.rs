use common::element::Element;
use servidor::parser::parse_element;

fn feed_and_parse(input: &[u8]) -> Element {
    let mut buf = input.to_vec();
    let got = parse_element(&mut buf)
        .expect("I/O error")
        .expect("No Element parsed");
    assert!(buf.is_empty(), "Buffer not fully consumed: {:?}", buf);
    got
}

#[test]
fn simple_string() {
    let e = feed_and_parse(b"+PONG\r\n");
    assert_eq!(e, Element::RedisString("PONG".into()));
}

#[test]
fn error() {
    let e = feed_and_parse(b"-ERR unknown key\r\n");
    assert_eq!(e, Element::ErrorType("ERR unknown key".into()));
}

#[test]
fn integer() {
    let e = feed_and_parse(b":12345\r\n");
    assert_eq!(e, Element::Integer(12345));
}

#[test]
fn bulk_string() {
    let e = feed_and_parse(b"$5\r\nhello\r\n");
    assert_eq!(e, Element::RedisString("hello".into()));
}

#[test]
fn null_bulk() {
    let e = feed_and_parse(b"$-1\r\n");
    // decisión de diseño: null bulk → Binary(Vec::new()) o List(vec![])
    assert_eq!(e, Element::Binary(Vec::new()));
}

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

#[test]
fn nested_array() {
    let raw = b"*2\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n";
    // equivale a [ [ "a", "b" ], "c" ]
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

#[test]
fn fragmentation() {
    // simulamos fragmentación en dos lecturas
    let part1 = b"*2\r\n$3\r\nfo";
    let part2 = b"o\r\n$3\r\nbar\r\n";
    let mut buf = part1.to_vec();
    // primer intento: no suficiente
    assert!(parse_element(&mut buf).unwrap().is_none());
    // añadimos el resto y reintentos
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
