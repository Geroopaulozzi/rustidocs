//! Tests de integración para el sistema Pub/Sub del servidor Redis-like.
//!
//! Verifican el comportamiento correcto de los comandos `SUBSCRIBE`, `UNSUBSCRIBE`,
//! `PSUBSCRIBE`, `PUNSUBSCRIBE` y `PUBLISH`, incluyendo:
//!
//! - Subscripciones múltiples.
//! - Publicación y entrega de mensajes.
//! - Patrones de subscripción (`foo*`).
//! - Confirmación del conteo correcto de suscriptores.

use common::element::Element;
use common::serializer::serialize_element;
use servidor::server::start;
use std::{
    fs,
    io::{ErrorKind, Read, Write},
    net::TcpStream,
    sync::Once,
    thread,
    time::Duration,
};

static START: Once = Once::new();

fn start_server() {
    START.call_once(|| {
        let base = env!("CARGO_MANIFEST_DIR");
        let tests_dir = format!("{}/tests", base);
        let conf_path = format!("{}/redis-test.conf", tests_dir);

        fs::create_dir_all(&tests_dir).unwrap();
        fs::write(
            &conf_path,
            "\
port 6382
logfile tests/test.log
",
        )
        .unwrap();

        thread::spawn(move || {
            start(&conf_path).unwrap();
        });

        thread::sleep(Duration::from_millis(200));
    });
}

fn send_elem(stream: &mut TcpStream, elem: &Element) {
    let cmd = serialize_element(elem);
    stream.write_all(cmd.as_bytes()).unwrap();
}

fn read_resp(stream: &mut TcpStream) -> String {
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut buf = [0u8; 512];
    match stream.read(&mut buf) {
        Ok(0) => panic!("Stream cerrado inesperadamente"),
        Ok(n) => String::from_utf8_lossy(&buf[..n]).to_string(),
        Err(e) if e.kind() == ErrorKind::WouldBlock => {
            panic!("read_resp: timeout esperando respuesta");
        }
        Err(e) => panic!("read_resp: error de lectura: {}", e),
    }
}

#[test]
fn test_subscribe_publish_unsubscribe() {
    start_server();

    let mut sub1 = TcpStream::connect("127.0.0.1:6382").unwrap();
    let mut sub2 = TcpStream::connect("127.0.0.1:6382").unwrap();
    let mut pubcli = TcpStream::connect("127.0.0.1:6382").unwrap();

    send_elem(
        &mut sub1,
        &Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString("chan".into()),
        ]),
    );
    assert!(read_resp(&mut sub1).contains("subscribe"));

    send_elem(
        &mut sub2,
        &Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString("chan".into()),
        ]),
    );
    assert!(read_resp(&mut sub2).contains("subscribe"));

    thread::sleep(Duration::from_millis(300));

    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("chan".into()),
            Element::RedisString("Hello".into()),
        ]),
    );

    let ack = read_resp(&mut pubcli);
    assert!(ack.contains(":2"), "Esperaba ack :2 pero recibí: {:?}", ack);

    let m1 = read_resp(&mut sub1);
    let m2 = read_resp(&mut sub2);
    assert!(m1.contains("message") && m1.contains("Hello"));
    assert!(m2.contains("message") && m2.contains("Hello"));

    send_elem(
        &mut sub1,
        &Element::List(vec![
            Element::RedisString("UNSUBSCRIBE".into()),
            Element::RedisString("chan".into()),
        ]),
    );
    assert!(read_resp(&mut sub1).contains("unsubscribe"));

    thread::sleep(Duration::from_millis(100));

    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("chan".into()),
            Element::RedisString("Second!".into()),
        ]),
    );

    let ack2 = read_resp(&mut pubcli);
    assert!(
        ack2.contains(":1"),
        "Esperaba ack :1 pero recibí: {:?}",
        ack2
    );

    let m2b = read_resp(&mut sub2);
    assert!(m2b.contains("Second!"));
}

#[test]
fn test_pattern_subscribe_publish_unsubscribe() {
    start_server();

    let mut sub = TcpStream::connect("127.0.0.1:6382").unwrap();
    send_elem(
        &mut sub,
        &Element::List(vec![
            Element::RedisString("PSUBSCRIBE".into()),
            Element::RedisString("foo*".into()),
        ]),
    );
    assert!(read_resp(&mut sub).contains("psubscribe"));

    let mut pubcli = TcpStream::connect("127.0.0.1:6382").unwrap();
    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("foo123".into()),
            Element::RedisString("World".into()),
        ]),
    );
    assert_eq!(read_resp(&mut pubcli), ":1\r\n");

    let m = read_resp(&mut sub);
    assert!(m.contains("message") && m.contains("World"));

    send_elem(
        &mut sub,
        &Element::List(vec![
            Element::RedisString("PUNSUBSCRIBE".into()),
            Element::RedisString("foo*".into()),
        ]),
    );
    assert!(read_resp(&mut sub).contains("punsubscribe"));

    thread::sleep(Duration::from_millis(100));

    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("foo123".into()),
            Element::RedisString("Again".into()),
        ]),
    );
    assert_eq!(read_resp(&mut pubcli), ":0\r\n");
}
