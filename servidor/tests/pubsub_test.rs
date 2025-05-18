//! Tests de integración para el sistema Pub/Sub del servidor Redis-like.
//!
//! Verifican el comportamiento correcto de los comandos `SUBSCRIBE`, `UNSUBSCRIBE`,
//! `PSUBSCRIBE`, `PUNSUBSCRIBE` y `PUBLISH`, incluyendo:
//! - Subscripciones múltiples.
//! - Publicación y entrega de mensajes.
//! - Patrones de subscripción (`foo*`).
//! - Confirmación del conteo correcto de suscriptores.

use common::element::Element;
use common::serializer::serialize_element;
use servidor::server::start;
use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    sync::Once,
    thread,
    time::Duration,
};

static START: Once = Once::new();

/// Arranca el servidor **una única vez** usando una configuración temporal en `tests/redis-test.conf`.
/// Espera brevemente para permitir que el `listener` se active.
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

        // Lanzamiento del servidor en background
        thread::spawn(move || {
            start(&conf_path).unwrap();
        });

        // Espera breve para asegurar que el servidor esté escuchando
        thread::sleep(Duration::from_millis(200));
    });
}

/// Serializa y envía un `Element` por el stream TCP.
fn send_elem(stream: &mut TcpStream, elem: &Element) {
    let cmd = serialize_element(elem);
    stream.write_all(cmd.as_bytes()).unwrap();
}

/// Lee una respuesta del stream TCP como `String`.
fn read_resp(stream: &mut TcpStream) -> String {
    let mut buf = [0u8; 512];
    let n = stream.read(&mut buf).unwrap();
    String::from_utf8_lossy(&buf[..n]).to_string()
}

/// Prueba de flujo básico: SUBSCRIBE → PUBLISH → mensaje recibido → UNSUBSCRIBE → no más mensajes.
#[test]
fn test_subscribe_publish_unsubscribe() {
    start_server();

    let mut sub1 = TcpStream::connect("127.0.0.1:6382").unwrap();
    let mut sub2 = TcpStream::connect("127.0.0.1:6382").unwrap();

    // Ambos clientes se suscriben al canal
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

    // Cliente publica mensaje
    let mut pubcli = TcpStream::connect("127.0.0.1:6382").unwrap();
    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("chan".into()),
            Element::RedisString("Hello".into()),
        ]),
    );
    assert_eq!(read_resp(&mut pubcli), ":2\r\n"); // 2 receptores

    // Ambos reciben el mensaje
    let m1 = read_resp(&mut sub1);
    assert!(m1.contains("message") && m1.contains("Hello"));
    let m2 = read_resp(&mut sub2);
    assert!(m2.contains("message") && m2.contains("Hello"));

    // sub1 se desuscribe
    send_elem(
        &mut sub1,
        &Element::List(vec![
            Element::RedisString("UNSUBSCRIBE".into()),
            Element::RedisString("chan".into()),
        ]),
    );
    assert!(read_resp(&mut sub1).contains("unsubscribe"));

    // Nuevo mensaje → solo lo recibe sub2
    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("chan".into()),
            Element::RedisString("Second!".into()),
        ]),
    );
    assert_eq!(read_resp(&mut pubcli), ":1\r\n");

    let m2b = read_resp(&mut sub2);
    assert!(m2b.contains("message") && m2b.contains("Second!"));
}

/// Verifica funcionalidad de `PSUBSCRIBE` y `PUNSUBSCRIBE` con patrones.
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

    // Publica en canal que coincide con patrón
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

    // PUNSUBSCRIBE → canal ya no debe recibir
    send_elem(
        &mut sub,
        &Element::List(vec![
            Element::RedisString("PUNSUBSCRIBE".into()),
            Element::RedisString("foo*".into()),
        ]),
    );
    assert!(read_resp(&mut sub).contains("punsubscribe"));

    // Publica nuevamente → no hay suscriptores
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
