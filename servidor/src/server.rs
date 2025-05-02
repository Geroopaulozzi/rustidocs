//! Módulo de servidor TCP: escucha conexiones y maneja clientes.

use crate::config::Config;
use crate::logger::FileLogger;
use crate::parser::parse_element;
use crate::resp_commands::{build_command_table, CommandHandler};
use common::serializer::serialize_element;
use common::element::Element;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
use std::thread;

/// Inicia el servidor TCP
pub fn start(cfg_path: &str) -> Result<(), String> {
    let config = Config::load(cfg_path)?;
    let logger = Arc::new(FileLogger::new(config.log_file.clone()));
    let addr = format!("0.0.0.0:{}", config.port);
    let listener = TcpListener::bind(&addr)
        .map_err(|e| format!("Error al bindear {}: {}", addr, e))?;

    logger.info(&format!("Server listening on {}", addr));

    // Construimos la tabla de comandos y la compartimos entre hilos
    let command_table: Arc<HashMap<String, CommandHandler>> = Arc::new(build_command_table());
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
                let table_cl = command_table.clone();

                thread::spawn(move || {
                    handle_client(stream, id, &logger_cl, table_cl);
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

/// Maneja la conexión de un cliente: parsea y despacha comandos
fn handle_client(
    mut stream: TcpStream,
    client_id: usize,
    logger: &FileLogger,
    command_table: Arc<HashMap<String, CommandHandler>>,
) {
    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];
    let mut db: HashMap<String, String> = HashMap::new();

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break, 
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    logger.info(&format!("Client {} sent element: {:?}", client_id, elem));

                    let response = if let Element::List(ref items) = elem {
                        if let Some(Element::RedisString(cmd_raw)) = items.get(0) {
                            let cmd = cmd_raw.to_uppercase();
                            if let Some(handler) = command_table.get(&cmd) {
                                let resp_elem = handler(&elem, &mut db);
                                serialize_element(&resp_elem)
                            } else {
                                "-ERR unknown command\r\n".to_string()
                            }
                        } else {
                            "-ERR comando mal formado\r\n".to_string()
                        }
                    } else {
                        "-ERR comando mal formado\r\n".to_string()
                    };

                    if let Err(e) = stream.write_all(response.as_bytes()) {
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
