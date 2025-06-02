//! Módulo principal del servidor Redis-like en Rust.
//!
//! Este servidor:
//! - Acepta conexiones TCP y lanza un hilo por cliente.
//! - Soporta comandos RESP comunes (`SET`, `GET`, etc.) y Pub/Sub (`SUBSCRIBE`, `PUBLISH`, etc.).
//! - Tiene un logger centralizado con canal (`ServerLogger`) para eventos de log.
//! - Carga una snapshot de infraestructura inicial si está configurada.
//! - Realiza backups automáticos cada 1 hora con timestamp.

use crate::redis_commands::get_command_handler;
use crate::redis_commands::pubsub::get_pubsub_handler;
use crate::server_logger::Event;
use crate::server_logger::Event::{ErrorEvent, Information};
use crate::{
    config::Config,
    infrastructure::Infrastructure,
    redis_commands::pubsub::{PubSubContext, PubSubRegistry},
    server_logger::ServerLogger,
};
use chrono::Local;
use common::element::Element;
use common::parser::parse_element;
use common::errors::Error::*;
use common::serializer::serialize_element;
use std::fs::File;
use std::sync::RwLock;
use std::sync::mpsc::Sender;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
};

type GlobalPubSubMessage = (String, String);

/// Carga el estado de infraestructura desde un archivo de snapshot (si está configurado).
///
/// # Argumentos
/// - `snapshot_file_path`: Ruta opcional a un archivo `.bkp`.
///
/// # Retorna
/// - `Ok` con la infraestructura envuelta en un `Arc<RwLock<>>`.
/// - `Err` si el archivo no existe o hay error de parsing.
fn generate_infrastructure(
    snapshot_file_path: Option<String>,
) -> Result<Arc<RwLock<Infrastructure>>, common::errors::Error> {
    let file_path = match snapshot_file_path {
        Some(file_path) => file_path,
        None => return Err(PathNotConfigured),
    };
    let mut file = File::open(&file_path).map_err(|_| InvalidPath)?;
    let infrastructure = Infrastructure::load(&mut file)?;
    Ok(Arc::new(RwLock::new(infrastructure)))
}

/// Realiza un respaldo de la base de datos a disco cada hora.
///
/// # Detalles
/// - El archivo se guarda como `<YYYY-MM-DD HH:MM:SS>.bkp`.
/// - Se loguean errores o confirmaciones a través de `logger_sender`.
fn backup_database(database: Arc<RwLock<Infrastructure>>, logger_sender: Sender<Event>) {
    loop {
        thread::sleep(std::time::Duration::from_secs(3600));
        let time = Local::now();
        let formatted_time = time.format("%Y-%m-%d %H:%M:%S").to_string();
        let file_path = format!("{}.bkp", formatted_time);
        let mut file = match File::create(&file_path) {
            Ok(file) => file,
            Err(_) => {
                let _ = logger_sender.send(ErrorEvent(
                    "Could not create file, database is not being backed up".into(),
                ));
                break;
            }
        };
        let db_read = database.read().unwrap();
        match db_read.dump(&mut file) {
            Ok(_) => {
                let _ = logger_sender.send(Information(format!(
                    "Snapshot created successfully at {}",
                    formatted_time
                )));
            }
            Err(e) => {
                let _ = logger_sender.send(ErrorEvent(e.to_string()));
            }
        }
    }
}

fn start_pubsub_dispatcher(
    registry: Arc<PubSubRegistry>,
    rx: mpsc::Receiver<GlobalPubSubMessage>,
) {
    thread::spawn(move || {
        for (channel, message) in rx {
            let payload = Element::List(vec![
                Element::RedisString("message".into()),
                Element::RedisString(channel.clone()),
                Element::RedisString(message.clone()),
            ]);
            let serialized = serialize_element(&payload);

            {
                let ch = registry.channels.lock().unwrap();
                if let Some(list) = ch.get(&channel) {
                    for (_id, tx) in list {
                        let _ = tx.send(serialized.clone());
                    }
                }
            }

            {
                let pat = registry.patterns.lock().unwrap();
                for (pattern, list) in pat.iter() {
                    if crate::redis_commands::pubsub::matches_simple_pattern(pattern, &channel) {
                        for (_id, tx) in list {
                            let _ = tx.send(serialized.clone());
                        }
                    }
                }
            }
        }
    });
}

/// Inicia el servidor TCP, el logger, y los hilos de backup y manejo de conexiones.
///
/// # Flujo:
/// 1. Carga la configuración.
/// 2. Inicializa el logger y lo lanza.
/// 3. Intenta cargar snapshot inicial.
/// 4. Lanza el hilo de backup.
/// 5. Abre el socket TCP y espera clientes.
pub fn start(cfg_path: &str) -> Result<(), String> {
    let config = Config::load(cfg_path)?;
    let mut logger = ServerLogger::new(config.log_file.clone(), 1);
    let logger_sender = logger.get_sender();
    thread::spawn(move || logger.listen());

    let database = match generate_infrastructure(config.snapshot_file) {
        Ok(db) => db,
        Err(_) => {
            let _ = logger_sender.send(ErrorEvent(
                "Could not load infrastructure from database".into(),
            ));
            Arc::new(RwLock::new(Infrastructure::new()))
        }
    };

    // Lanza backup periódico
    let db_clone = Arc::clone(&database);
    let sender_clone = logger_sender.clone();
    thread::spawn(move || backup_database(db_clone, sender_clone));

    let addr = format!("0.0.0.0:{}", config.port);
    let listener =
        TcpListener::bind(&addr).map_err(|e| format!("Error al bindear {}: {}", addr, e))?;
    let _ = logger_sender.send(Information(format!("Server listening on {}", addr)));

    let counter = Arc::new(AtomicUsize::new(1));
    let registry = Arc::new(PubSubRegistry::new());
    let (global_pub_tx, global_pub_rx) = mpsc::channel::<GlobalPubSubMessage>();

    start_pubsub_dispatcher(Arc::clone(&registry), global_pub_rx);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let id = counter.fetch_add(1, Ordering::Relaxed);
                let peer = stream
                    .peer_addr()
                    .map(|p| p.to_string())
                    .unwrap_or("desconocido".into());
                let _ =
                    logger_sender.send(Information(format!("Client {} connected: {}", id, peer)));

                let db_cl = Arc::clone(&database);
                let log_cl = logger_sender.clone();
                let reg_cl = Arc::clone(&registry);
                let cnt_cl = Arc::clone(&counter);
                let tx_cl = global_pub_tx.clone();

                thread::spawn(move || {
                    handle_client(stream, id, log_cl, reg_cl, db_cl, tx_cl);
                    cnt_cl.fetch_sub(1, Ordering::Relaxed);
                });
            }
            Err(e) => {
                let _ = logger_sender.send(ErrorEvent(format!("Error accept: {}", e)));
            }
        }
    }

    Ok(())
}

/// Maneja la sesión de un cliente TCP.
///
/// - Reutiliza un único hilo de escritura al socket usando un canal (`write_tx`).
/// - Reenvía mensajes Pub/Sub al mismo hilo de escritura (`pub_tx`).
/// - Ejecuta comandos RESP y envía respuestas serializadas.
///
/// # Argumentos
/// - `stream`: Conexión TCP.
/// - `client_id`: Identificador único del cliente.
/// - `logger`: Canal para emitir eventos de log.
/// - `cmd_table`, `ps_table`: Tablas de dispatch para comandos.
/// - `registry`: Registro de subscripciones Pub/Sub.
/// - `db`: Base de datos compartida protegida por RwLock.
fn handle_client(
    mut stream: TcpStream,
    client_id: usize,
    logger: Sender<Event>,
    registry: Arc<PubSubRegistry>,
    db: Arc<RwLock<Infrastructure>>,
    global_pub_tx: mpsc::Sender<GlobalPubSubMessage>,
) {
    let (write_tx, write_rx) = mpsc::channel::<String>();

    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();

    // Hilo único de escritura
    let mut writer = stream.try_clone().unwrap();
    thread::spawn(move || {
        for msg in write_rx {
            if writer.write_all(msg.as_bytes()).is_err() {
                break;
            }
        }
    });

    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => {
                let _ = logger.send(Information(format!("Client {} disconnected", client_id)));
                break;
            }
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    let cmd = match &elem {
                        Element::List(items) => match &items[0] {
                            Element::RedisString(s) => s.to_uppercase(),
                            _ => String::new(),
                        },
                        _ => String::new(),
                    };

                    let mut ps_ctx = PubSubContext {
                        client_id,
                        write_tx: &write_tx,
                        global_pub_tx: &global_pub_tx,
                        registry: &registry,
                        my_channels: &mut my_channels,
                        my_patterns: &mut my_patterns,
                    };                    

                    let reply = if let Some(handler) = get_pubsub_handler(cmd.clone()) {
                        handler(&elem, db.clone(), &mut ps_ctx)
                    } else if let Some(handler) = get_command_handler(cmd.clone()) {
                        handler(&elem, db.clone(), logger.clone(), client_id)
                    } else {
                        Element::ErrorType("ERR unknown command".into())
                    };

                    let out = serialize_element(&reply);
                    if let Err(e) = write_tx.send(out) {
                        let _ = logger.send(ErrorEvent(format!(
                            "Client {} send error: {}",
                            client_id, e
                        )));
                        return;
                    }
                }
            }
            Err(e) => {
                let _ = logger.send(ErrorEvent(format!(
                    "Client {} read error: {}",
                    client_id, e
                )));
                break;
            }
        }
    }
}
