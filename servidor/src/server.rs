//! Módulo principal del servidor.
//!
//! Se encarga de iniciar el servidor, aceptar conexiones entrantes, y lanzar
//! un hilo por cliente que manejará la sesión, incluyendo comandos y suscripciones.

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

/// Inicia el servidor TCP Redis personalizado.
///
/// Esta función:
/// - Carga la configuración desde el archivo indicado (`cfg_path`)
/// - Inicializa los recursos compartidos (logger, comandos, pubsub)
/// - Abre un socket TCP y escucha conexiones entrantes
/// - Por cada cliente, lanza un hilo que ejecuta `handle_client`
///
/// # Argumentos
/// - `cfg_path`: Ruta al archivo `redis.conf` de configuración.
///
/// # Retorna
/// - `Ok(())` si el servidor inicia correctamente.
/// - `Err(String)` si ocurre un error al bindear el socket.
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

/// Maneja la sesión de un cliente conectado al servidor.
///
/// Este hilo:
/// - Inicializa la infraestructura del cliente (db, canal de salida, etc.)
/// - Lanza un hilo que escribe al socket usando `write_rx`
/// - Lanza otro hilo que reenvía mensajes Pub/Sub al canal de escritura
/// - Entra en un bucle que lee comandos RESP del cliente, los interpreta y
///   reenvía la respuesta por `write_tx`
///
/// Todos los mensajes se escriben desde un solo hilo, lo que evita condiciones
/// de carrera y asegura que las respuestas y mensajes Pub/Sub se entreguen
/// ordenadamente.
///
/// # Argumentos
/// - `stream`: Socket TCP abierto con el cliente.
/// - `client_id`: ID único del cliente.
/// - `logger`: Referencia al logger compartido.
/// - `cmd_table`: Tabla de comandos regulares (ej. `GET`, `SET`, etc.).
/// - `ps_table`: Tabla de comandos Pub/Sub (ej. `SUBSCRIBE`, `PUBLISH`, etc.).
/// - `registry`: Registro global de suscripciones y patrones Pub/Sub.
fn handle_client(
    mut stream: TcpStream,
    client_id: usize,
    logger: &FileLogger,
    cmd_table: Arc<HashMap<String, CommandHandler>>,
    ps_table: Arc<HashMap<String, PubSubHandler>>,
    registry: Arc<PubSubRegistry>,
) {
    let (write_tx, write_rx) = mpsc::channel::<String>();
    let (pub_tx, pub_rx) = mpsc::channel::<String>();

    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();
    let mut db = Infrastructure::new();

    let mut writer = stream.try_clone().unwrap();
    thread::spawn(move || {
        for msg in write_rx {
            if writer.write_all(msg.as_bytes()).is_err() {
                break;
            }
        }
    });

    let write_tx_pub = write_tx.clone();
    thread::spawn(move || {
        for msg in pub_rx {
            if write_tx_pub.send(msg).is_err() {
                break;
            }
        }
    });

    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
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

                    let reply = if let Some(&h) = ps_table.get(&cmd) {
                        h(&elem, &mut db, &mut ps_ctx)
                    } else if let Some(&h) = cmd_table.get(&cmd) {
                        h(&elem, &mut db)
                    } else {
                        Element::ErrorType("ERR unknown command".into())
                    };

                    let out = serialize_element(&reply);
                    if let Err(e) = write_tx.send(out) {
                        logger.error(&format!("Client {} send error: {}", client_id, e));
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
