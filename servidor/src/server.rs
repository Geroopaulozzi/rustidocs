//! Módulo de servidor TCP: escucha conexiones y maneja clientes.

use crate::config::Config;
use crate::logger::FileLogger;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use std::io::{Read, Write};
use std::thread;
use crate::parser::parse_element;

/// Inicia el servidor TCP
pub fn start(cfg_path: &str) -> Result<(), String> {
    let config = Config::load(cfg_path)?;
    let logger = Arc::new(FileLogger::new(config.log_file.clone()));
    let addr = format!("0.0.0.0:{}", config.port);
    let listener = TcpListener::bind(&addr)
        .map_err(|e| format!("Error al bindear {}: {}", addr, e))?;

    logger.info(&format!("Server listening on {}", addr));

    let counter = Arc::new(AtomicUsize::new(1));
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let id = counter.fetch_add(1, Ordering::Relaxed);
                let peer = stream.peer_addr()
                    .map(|p| p.to_string())
                    .unwrap_or_else(|_| "desconocido".into());
                logger.info(&format!("Client {} connected: {}", id, peer));
                let logger_cl = logger.clone();
                let counter_cl = counter.clone();
                thread::spawn(move || {
                    handle_client(stream, id, &logger_cl);
                    logger_cl.info(&format!("Client {} disconnected", id));
                    let _ = counter_cl.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Err(e) => {
                logger.error(&format!("Error accept: {}", e));
            }
        }
    }
    Ok(())
}

/// Maneja la conexión de un cliente: eco de datos recibidos.
fn handle_client(mut stream: TcpStream, client_id: usize, logger: &FileLogger) {
    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break, // cliente cerró
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);

                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    logger.info(&format!("Client {} sent element: {:?}", client_id, elem));
                    // TODO: mapear Frame → comando y ejecutar
                    // Por ahora, devolvemos un simple "+OK\r\n"
                    if let Err(e) = stream.write_all(b"+OK\r\n") {
                        logger.error(&format!("Client {} write error: {}", client_id, e));
                        return;
                    }
                }
            }
            Err(e) => {
                logger.error(&format!("Client {} read error: {}", client_id, e));
                break;
            }
        }
    }
}
