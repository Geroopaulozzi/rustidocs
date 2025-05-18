use crate::server_logger::Event;
use crate::server_logger::Event::{ErrorEvent, Information};
use crate::{
    config::Config,
    infrastructure::Infrastructure,
    parser::parse_element,
    redis_commands::pubsub::{PubSubContext, PubSubHandler, PubSubRegistry, build_pubsub_table},
    redis_commands::{CommandHandler, build_command_table},
    server_logger::ServerLogger,
};
use chrono::Local;
use common::element::Element;
use common::errors::Error::*;
use common::serializer::serialize_element;
use std::fs::File;
use std::sync::RwLock;
use std::sync::mpsc::Sender;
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

fn generate_infrastructure(
    snapshot_file_path: Option<String>,
) -> Result<Arc<RwLock<Infrastructure>>, common::errors::Error> {
    let file_path = match snapshot_file_path {
        Some(file_path) => file_path,
        None => return Err(PathNotConfigured),
    };
    let mut file = match File::open(&file_path) {
        Ok(file) => file,
        Err(_) => return Err(InvalidPath),
    };
    let infrastructure = Infrastructure::load(&mut file)?;

    Ok(Arc::new(RwLock::new(infrastructure)))
}

fn backup_database(database: Arc<RwLock<Infrastructure>>, logger_sender: Sender<Event>) {
    loop {
        let time = Local::now();
        let formatted_time = time.format("%Y-%m-%d %H:%M:%S").to_string();
        thread::sleep(std::time::Duration::from_secs(3600));
        let file_path = format!("{}.bkp", formatted_time.clone());
        let mut file = match File::create(&file_path) {
            Ok(file) => file,
            Err(_) => {
                _ = logger_sender.send(Event::ErrorEvent(
                    "Could not create file, database is not being backed up".to_string(),
                ));
                break;
            }
        };
        {
            let database_lock = database.read().unwrap();
            let result = database_lock.dump(&mut file);
            match result {
                Ok(_) => {
                    _ = logger_sender.send(Information(format!(
                        "Snapshot created successfully at {}",
                        formatted_time
                    )))
                }
                Err(error) => _ = logger_sender.send(Event::ErrorEvent(error.to_string())),
            }
        }
    }
}

pub fn start(cfg_path: &str) -> Result<(), String> {
    let config = Config::load(cfg_path)?;
    let mut logger = ServerLogger::new(config.log_file.clone(), 1);
    let logger_sender = logger.get_sender();
    thread::spawn(move || {
        logger.listen();
    });
    let database = match generate_infrastructure(config.snapshot_file) {
        Ok(database) => database,
        Err(_) => {
            _ = logger_sender.send(ErrorEvent(
                "Could not load infrastructure from database".to_string(),
            ));
            Arc::new(RwLock::new(Infrastructure::new()))
        }
    };
    let db_clone = database.clone();
    let sender = logger_sender.clone();
    thread::spawn(move || {
        backup_database(db_clone, sender);
    });

    //let logger = Arc::new(FileLogger::new(config.log_file.clone()));
    let addr = format!("0.0.0.0:{}", config.port);
    let listener =
        TcpListener::bind(&addr).map_err(|e| format!("Error al bindear {}: {}", addr, e))?;
    //logger.info(&format!("Server listening on {}", addr));
    _ = logger_sender.send(Information(format!("Server listening on {}", addr)));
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
                //logger.info(&format!("Client {} connected: {}", id, peer));
                _ = logger_sender.send(Information(format!("Client {} connected: {}", id, peer)));

                let db = database.clone();
                let logger_cl = logger_sender.clone();
                let cmd_cl = cmd_table.clone();
                let ps_cl = ps_table.clone();
                let reg_cl = registry.clone();
                let cnt_cl = counter.clone();

                thread::spawn(move || {
                    handle_client(stream, id, logger_cl, cmd_cl, ps_cl, reg_cl, db);
                    cnt_cl.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Err(e) => _ = logger_sender.send(Event::ErrorEvent(format!("Error accept: {}", e))), //logger.error(&format!("Error accept: {}", e)),
        }
    }
    Ok(())
}

fn handle_client(
    mut stream: TcpStream,
    client_id: usize,
    logger: Sender<Event>,
    cmd_table: Arc<HashMap<String, CommandHandler>>,
    ps_table: Arc<HashMap<String, PubSubHandler>>,
    registry: Arc<PubSubRegistry>,
    db: Arc<RwLock<Infrastructure>>,
) {
    let (pub_tx, pub_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();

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
            Ok(0) => {
                _ = logger.send(Information(format!("Client {} disconnected", client_id)));
                break;
            } // cliente desconectó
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
                        h(&elem, db.clone(), &mut ps_ctx)
                    } else if let Some(&h) = cmd_table.get(&cmd) {
                        h(&elem, db.clone())
                    } else {
                        Element::ErrorType("ERR unknown command".into())
                    };

                    let out = serialize_element(&reply);
                    if let Err(e) = stream.write_all(out.as_bytes()) {
                        //logger.error(&format!("Client {} write error: {}", client_id, e));
                        _ = logger.send(Event::ErrorEvent(format!(
                            "Client {} write error: {}",
                            client_id, e
                        )));
                        return;
                    }
                }
            }
            Err(e) => {
                //logger.error(&format!("Client {} read error: {}", client_id, e));
                _ = logger.send(Event::ErrorEvent(format!("Error read: {}", e)));
                break;
            }
        }
    }
}
