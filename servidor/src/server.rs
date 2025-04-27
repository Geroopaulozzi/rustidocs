//! Módulo de servidor TCP: escucha conexiones y maneja clientes.

use crate::config::Config;
use crate::logger::FileLogger;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use std::io::{Read, Write};
use std::thread;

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
    let mut buf = [0u8; 1024];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break, // cierre de conexión
            Ok(n) => {
                if stream.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
            Err(e) => {
                logger.error(&format!("Client {} read error: {}", client_id, e));
                break;
            }
        }
    }
}
