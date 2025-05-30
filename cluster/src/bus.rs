use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

pub fn iniciar_cluster_bus(puerto: u16, id: String) {
    thread::spawn(move || {
        let listener = TcpListener::bind(("127.0.0.1", puerto))
            .expect(&format!("No se pudo abrir el puerto {}", puerto));
        println!("[{}] Bus activo en {}", id, puerto);

        for stream in listener.incoming() {
            if let Ok(stream) = stream {
                let id_clone = id.clone();
                thread::spawn(move || {
                    manejar_stream(stream, &id_clone);
                });
            }
        }
    });
}

fn manejar_stream(mut stream: TcpStream, id: &str) {
    let mut reader = BufReader::new(&stream);
    let mut buffer = String::new();

    if let Ok(_) = reader.read_line(&mut buffer) {
        let msg = buffer.trim();
        println!("[{}] Recibido: {}", id, msg);
        if msg.starts_with("PING") {
            let _ = stream.write_all(format!("PONG {}\n", id).as_bytes());
        } else if msg.starts_with("MEET") {
            let _ = stream.write_all(format!("MEET_ACK {}\n", id).as_bytes());
        }
    }
}
