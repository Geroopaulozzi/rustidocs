use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

pub fn enviar_meet(dest_ip: &str, puerto: u16, mi_id: &str) -> Option<String> {
    if let Ok(mut stream) = TcpStream::connect((dest_ip, puerto)) {
        let _ = stream.write_all(format!("MEET {}\n", mi_id).as_bytes());
        let mut reader = BufReader::new(stream);
        let mut respuesta = String::new();
        if reader.read_line(&mut respuesta).is_ok() {
            println!("[{}] Respuesta: {}", mi_id, respuesta.trim());
            return Some(respuesta.trim().to_string());
        }
    } else {
        println!("[{}] No pudo conectar a {}", mi_id, puerto);
    }

    None
}
