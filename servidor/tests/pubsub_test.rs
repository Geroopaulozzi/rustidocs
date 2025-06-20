use common::element::Element;
use common::serializer::serialize_element;
use std::{
    io::{ErrorKind, Read, Write, BufReader},
    net::{TcpStream, ToSocketAddrs},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

fn lanzar_nodo(path: &str) -> Child {
    Command::new("cargo")
        .args(["run", "--bin", "nodo_main", "--", path])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("No se pudo lanzar nodo")
}

fn esperar_tcp_puerto(puerto: u16, timeout: Duration) -> bool {
    let inicio = Instant::now();
    while inicio.elapsed() < timeout {
        if TcpStream::connect(("127.0.0.1", puerto)).is_ok() {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    false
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
fn test_pubsub_nodo_individual() {
    // Lanzar nodo_0
    let mut nodo = lanzar_nodo("../nodos/nodo_0.conf");

    // Esperar que puerto 7000 esté activo
    assert!(
        esperar_tcp_puerto(7000, Duration::from_secs(5)),
        "El nodo no levantó en el puerto 7000"
    );

    // Conectarse como clientes
    let mut sub1 = TcpStream::connect("127.0.0.1:7000").unwrap();
    let mut sub2 = TcpStream::connect("127.0.0.1:7000").unwrap();
    let mut pubcli = TcpStream::connect("127.0.0.1:7000").unwrap();

    // SUBSCRIBE canal
    send_elem(
        &mut sub1,
        &Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString("canal".into()),
        ]),
    );
    assert!(read_resp(&mut sub1).contains("subscribe"));

    send_elem(
        &mut sub2,
        &Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString("canal".into()),
        ]),
    );
    assert!(read_resp(&mut sub2).contains("subscribe"));

    thread::sleep(Duration::from_millis(300));

    // PUBLISH mensaje
    send_elem(
        &mut pubcli,
        &Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString("canal".into()),
            Element::RedisString("Hola!".into()),
        ]),
    );

    let ack = read_resp(&mut pubcli);
    assert!(
        ack.contains(":2"),
        "Esperaba ack :2 pero recibí: {:?}", ack
    );

    let m1 = read_resp(&mut sub1);
    let m2 = read_resp(&mut sub2);
    assert!(m1.contains("message") && m1.contains("Hola!"));
    assert!(m2.contains("message") && m2.contains("Hola!"));

    let _ = nodo.kill();
}
