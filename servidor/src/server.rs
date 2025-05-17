use crate::{
    config::Config,
    infrastructure::Infrastructure,
    logger::FileLogger,
    parser::parse_element,
    redis_commands::pubsub::{PubSubContext, PubSubHandler, PubSubRegistry, build_pubsub_table},
    redis_commands::{CommandHandler, build_command_table},
};
use common::element::Element;
use common::serializer::serialize_element;
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
};

pub fn start(cfg_path: &str) -> Result<(), String> {
    let config = Config::load(cfg_path)?;
    let logger = Arc::new(FileLogger::new(config.log_file.clone()));
    let addr = format!("0.0.0.0:{}", config.port);
    let listener =
        TcpListener::bind(&addr).map_err(|e| format!("Error al bindear {}: {}", addr, e))?;
    logger.info(&format!("Server listening on {}", addr));

    let cmd_table = Arc::new(build_command_table());
    let ps_table = Arc::new(build_pubsub_table());
    let counter = Arc::new(AtomicUsize::new(1));
    let registry = Arc::new(PubSubRegistry::new());

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let id = counter.fetch_add(1, Ordering::Relaxed);
                let peer = stream
                    .peer_addr()
                    .map(|p| p.to_string())
                    .unwrap_or_else(|_| "desconocido".into());
                logger.info(&format!("Client {} connected: {}", id, peer));

                let logger_cl = logger.clone();
                let cmd_cl = cmd_table.clone();
                let ps_cl = ps_table.clone();
                let reg_cl = registry.clone();
                let cnt_cl = counter.clone();

                thread::spawn(move || {
                    handle_client(stream, id, &logger_cl, cmd_cl, ps_cl, reg_cl);
                    logger_cl.info(&format!("Client {} disconnected", id));
                    cnt_cl.fetch_sub(1, Ordering::Relaxed);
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
    cmd_table: Arc<HashMap<String, CommandHandler>>,
    ps_table: Arc<HashMap<String, PubSubHandler>>,
    registry: Arc<PubSubRegistry>,
) {
    let (pub_tx, pub_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();

    let mut db = Infrastructure::new();

    {
        let mut writer = stream.try_clone().unwrap();
        //Receiver
        thread::spawn(move || {
            for msg in pub_rx {
                let _ = writer.write_all(msg.as_bytes());
            }
        });
    }

    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break, // cliente desconectó
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    let cmd = if let Element::List(items) = &elem {
                        if let Element::RedisString(c) = &items[0] {
                            c.to_uppercase()
                        } else {
                            String::new()
                        }
                    } else {
                        String::new()
                    };

                    let mut ps_ctx = PubSubContext {
                        client_id,
                        pub_tx: &pub_tx,
                        registry: &registry,
                        my_channels: &mut my_channels,
                        my_patterns: &mut my_patterns,
                    };

                    // Despacha
                    let reply = if let Some(&h) = ps_table.get(&cmd) {
                        h(&elem, &mut db, &mut ps_ctx)
                    } else if let Some(&h) = cmd_table.get(&cmd) {
                        h(&elem, &mut db)
                    } else {
                        Element::ErrorType("ERR unknown command".into())
                    };

                    let out = serialize_element(&reply);
                    if let Err(e) = stream.write_all(out.as_bytes()) {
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
