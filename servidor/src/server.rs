//! Módulo de servidor TCP: escucha conexiones y maneja clientes.

use crate::config::Config;
use crate::logger::FileLogger;
use crate::parser::parse_element;
use crate::pubsub::PubSubRegistry;
use crate::resp_commands::{build_command_table, CommandHandler};
use common::element::Element;
use common::serializer::serialize_element;
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, mpsc, atomic::{AtomicUsize, Ordering}},
    thread,
};

/// Inicia el servidor TCP
pub fn start(cfg_path: &str) -> Result<(), String> {
    let config = Config::load(cfg_path)?;
    let logger = Arc::new(FileLogger::new(config.log_file.clone()));
    let addr = format!("0.0.0.0:{}", config.port);
    let listener = TcpListener::bind(&addr)
        .map_err(|e| format!("Error al bindear {}: {}", addr, e))?;
    logger.info(&format!("Server listening on {}", addr));

    let command_table = Arc::new(build_command_table());
    let counter = Arc::new(AtomicUsize::new(1));
    let registry = Arc::new(PubSubRegistry::new());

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
                let registry_cl = registry.clone();

                thread::spawn(move || {
                    handle_client(stream, id, &logger_cl, table_cl, registry_cl);
                    logger_cl.info(&format!("Client {} disconnected", id));
                    let _ = counter_cl.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Err(e) => logger.error(&format!("Error accept: {}", e)),
        }
    }
    Ok(())
}

fn handle_client(
    mut stream: TcpStream,
    client_id: usize,
    logger: &FileLogger,
    command_table: Arc<HashMap<String, CommandHandler>>,
    registry: Arc<PubSubRegistry>,
) {
    let (pub_tx, pub_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];
    let mut db: HashMap<String, String> = HashMap::new();

    // Hilo que escribe en el socket cada mensaje que llegue por pub_rx
    {
        let mut writer = stream.try_clone().unwrap();
        thread::spawn(move || {
            for msg in pub_rx {
                let _ = writer.write_all(msg.as_bytes());
            }
        });
    }

    // Bucle lectura
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    let response = if let Element::List(items) = elem {
                        if let Element::RedisString(cmd_raw) = &items[0] {
                            let cmd = cmd_raw.to_uppercase();
                            match cmd.as_str() {
                                "SUBSCRIBE" => {
                                    if let Element::RedisString(chan) = &items[1] {
                                        let count = registry.subscribe(chan, client_id, pub_tx.clone());
                                        my_channels.push(chan.clone());
                                        let ack = Element::List(vec![
                                            Element::RedisString("subscribe".into()),
                                            Element::RedisString(chan.clone()),
                                            Element::Integer(count),
                                        ]);
                                        serialize_element(&ack)
                                    } else {
                                        "-ERR SUBSCRIBE requiere canal\r\n".into()
                                    }
                                }
                                "UNSUBSCRIBE" => {
                                    if let Element::RedisString(chan) = &items[1] {
                                        let count = registry.unsubscribe(chan, client_id);
                                        my_channels.retain(|c| c != chan);
                                        let ack = Element::List(vec![
                                            Element::RedisString("unsubscribe".into()),
                                            Element::RedisString(chan.clone()),
                                            Element::Integer(count),
                                        ]);
                                        serialize_element(&ack)
                                    } else {
                                        "-ERR UNSUBSCRIBE requiere canal\r\n".into()
                                    }
                                }
                                "PUBLISH" => {
                                    if let (Element::RedisString(chan), Element::RedisString(msg)) =
                                        (&items[1], &items[2])
                                    {
                                        let sent = registry.publish(chan, msg);
                                        serialize_element(&Element::Integer(sent))
                                    } else {
                                        "-ERR PUBLISH requiere canal y mensaje\r\n".into()
                                    }
                                }
                                other if command_table.contains_key(&cmd) => {
                                    let handler = &command_table[&cmd];
                                    let resp = handler(&Element::List(items), &mut db);
                                    serialize_element(&resp)
                                }
                                _ => "-ERR unknown command\r\n".into(),
                            }
                        } else {
                            "-ERR comando mal formado\r\n".into()
                        }
                    } else {
                        "-ERR comando mal formado\r\n".into()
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
