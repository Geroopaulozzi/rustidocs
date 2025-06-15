use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;

use common::element::Element;
use common::parser::parse_element;

#[derive(Clone)]
pub struct ConexionCliente {
    pub stream: Arc<Mutex<TcpStream>>,
    pub canales: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl ConexionCliente {
    pub fn nueva(direccion: &str) -> std::io::Result<Self> {
        let stream = TcpStream::connect(direccion)?;
        let stream = Arc::new(Mutex::new(stream));
        let canales = Arc::new(Mutex::new(HashMap::new()));
        Ok(Self { stream, canales })
    }

    pub fn enviar_comando(&self, cmd: &str) {
        let mut stream = self.stream.lock().unwrap();
        let comando = format!("{}\r\n", cmd);
        let _ = stream.write_all(comando.as_bytes());
    }

    pub fn suscribirse_a_canal(&self, canal: &str) {
        let comando = Element::List(vec![
            Element::RedisString("SUBSCRIBE".to_string()),
            Element::RedisString(canal.to_string()),
        ]);
        let serializado = common::serializer::serialize_element(&comando);

        let mut stream = self.stream.lock().unwrap();
        let _ = stream.write_all(serializado.as_bytes());

        self.canales.lock().unwrap().entry(canal.to_string()).or_default();
    }

    pub fn escuchar(&self) {
        let stream = Arc::clone(&self.stream);
        let canales = Arc::clone(&self.canales);
    
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];
    
            loop {
                let n = {
                    let mut s = match stream.lock() {
                        Ok(s) => s,
                        Err(_) => break,
                    };
                    match s.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => n,
                        Err(_) => break,
                    }
                };
    
                buffer.extend_from_slice(&tmp[..n]);
    
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    if let Element::List(partes) = elem {
                        if partes.len() == 3 {
                            if let Element::RedisString(canal) = &partes[1] {
                                if let Element::RedisString(payload) = &partes[2] {
                                    println!("Recibido mensaje en canal {}: {}", canal, payload); // debug
                                    canales.lock().unwrap()
                                        .entry(canal.clone())
                                        .or_default()
                                        .push(payload.clone());
                                }
                            }
                        }
                    }
                }
            }
        });
    }
    

    pub fn obtener_mensajes(&self, canal: &str) -> Vec<String> {
        self.canales
            .lock()
            .unwrap()
            .get(canal)
            .cloned()
            .unwrap_or_default()
    }

    pub fn limpiar_mensajes(&self, canal: &str) {
        self.canales.lock().unwrap().insert(canal.to_string(), vec![]);
    }
}
