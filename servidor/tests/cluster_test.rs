use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;
use std::io::{BufRead, BufReader};
use std::net::TcpStream;

/// Lanza un nodo y devuelve el proceso y su salida
fn lanzar_nodo_con_salida(config_path: &str) -> (Child, std::process::ChildStdout) {
    let mut child = Command::new("cargo")
        .args(["run", "--bin", "nodo_main", "--", config_path])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("No se pudo lanzar nodo");

    let stdout = child.stdout.take().expect("No se pudo capturar stdout");
    (child, stdout)
}

fn lanzar_cluster_manager() -> Child {
    Command::new("cargo")
        .args(["run", "--bin", "cluster_manager", "--", "./nodos"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("No se pudo lanzar cluster manager")
}

fn esperar_tcp_puertos(puertos: &[u16], timeout: Duration) -> usize {
    let inicio = std::time::Instant::now();
    loop {
        let activos = puertos.iter()
            .filter(|p| TcpStream::connect(("127.0.0.1", **p)).is_ok())
            .count();
        if activos == puertos.len() || inicio.elapsed() > timeout {
            return activos;
        }
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn test_lanzar_nodos_individualmente() {
    let mut nodos = vec![
        lanzar_nodo_con_salida("../nodos/nodo_0.conf"),
        lanzar_nodo_con_salida("../nodos/nodo_1.conf"),
        lanzar_nodo_con_salida("../nodos/nodo_2.conf"),
    ];

    let activos = esperar_tcp_puertos(&[7000, 7001, 7002], Duration::from_secs(5));
    assert_eq!(activos, 3, "No todos los nodos están activos");

    for (mut n, _) in nodos.drain(..) {
        let _ = n.kill();
    }
}

#[test]
fn test_cluster_manager_asigna_slots() {
    let nodos_info: Vec<_> = vec![
        lanzar_nodo_con_salida("../nodos/nodo_0.conf"),
        lanzar_nodo_con_salida("../nodos/nodo_1.conf"),
        lanzar_nodo_con_salida("../nodos/nodo_2.conf"),
    ];

    let mut procesos: Vec<_> = nodos_info.iter().map(|(c, _)| c.id()).collect();
    let salidas: Vec<_> = nodos_info.into_iter().map(|(_, out)| BufReader::new(out)).collect();

    thread::sleep(Duration::from_secs(3));
    let mut manager = lanzar_cluster_manager();
    thread::sleep(Duration::from_secs(6));

    for (i, mut reader) in salidas.into_iter().enumerate() {
        let mut tiene_slots = false;
        for _ in 0..10 {
            let mut linea = String::new();
            if let Ok(_) = reader.read_line(&mut linea) {
                if linea.contains("Slots") {
                    tiene_slots = true;
                    break;
                }
            }
        }
        assert!(tiene_slots, "El nodo {} no recibió slots", i);
    }

    let _ = manager.kill();
    for pid in procesos {
        let _ = Command::new("kill").arg("-9").arg(pid.to_string()).status();
    }
}

#[test]
fn test_cluster_gossip_funciona() {
    let nodos_info: Vec<_> = vec![
        lanzar_nodo_con_salida("../nodos/nodo_0.conf"),
        lanzar_nodo_con_salida("../nodos/nodo_1.conf"),
        lanzar_nodo_con_salida("../nodos/nodo_2.conf"),
    ];

    let mut procesos: Vec<_> = nodos_info.iter().map(|(c, _)| c.id()).collect();
    let salidas: Vec<_> = nodos_info.into_iter().map(|(_, out)| BufReader::new(out)).collect();

    thread::sleep(Duration::from_secs(3));
    let mut manager = lanzar_cluster_manager();
    thread::sleep(Duration::from_secs(10));

    for (i, mut reader) in salidas.into_iter().enumerate() {
        let mut conoce_dos = false;
        let mut nodos_conocidos = 0;
        for _ in 0..20 {
            let mut linea = String::new();
            if let Ok(_) = reader.read_line(&mut linea) {
                if linea.contains("Agrego") {
                    nodos_conocidos += 1;
                }
            }
        }
        if nodos_conocidos >= 2 {
            conoce_dos = true;
        }
        assert!(conoce_dos, "Nodo {} no conoce a al menos 2 nodos", i);
    }

    let _ = manager.kill();
    for pid in procesos {
        let _ = Command::new("kill").arg("-9").arg(pid.to_string()).status();
    }
}