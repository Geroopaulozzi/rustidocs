use crate::cluster::backup::iniciar_backup_periodico;
use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::new_command_handler::new_command_handler;
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::NodoInfo;
use crate::redis_commands::pubsub::{PubSubContext, PubSubRegistry, get_pubsub_handler};
use crate::server_logger::Event;
use common::element::Element;
use common::parser::parse_element;
use common::serializer::serialize_element;

use crate::user_db::UserDatabase;
use common::errors::Error;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::Sender;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::collections::HashMap;
use std::thread;

type GlobalPubSubMessage = (String, String);

#[derive(Clone)]
pub struct BusBroadcastHelper {
    pub bus: Arc<ClusterBus>,
    pub nodo_id: String,
    pub tabla_nodos: Arc<Mutex<HashMap<String, NodoInfo>>>,
}

pub fn iniciar_tcp_server(
    nodo: Arc<Mutex<Nodo>>,
    puerto: u16,
    registry: Arc<PubSubRegistry>,
    bus: Arc<ClusterBus>,
) {
    let addr = format!("0.0.0.0:{}", puerto);
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(e) => {
            if let Ok(n) = nodo.lock() {
                n.log_error(&format!("Error al bindear servidor TCP en {}: {}", addr, e));
            }
            return;
        }
    };

    let nodo_id = match nodo.lock() {
        Ok(n) => n.info.id.clone(),
        Err(e) => {
            let n = e.into_inner();
            n.log_error("Error al obtener lock de nodo al iniciar servidor TCP");
            return;
        }
    };

    if let Ok(n) = nodo.lock() {
        n.log_important(&format!(
            "[{}] Servidor TCP escuchando en {}",
            nodo_id, addr
        ));
    }

    let (global_pub_tx, global_pub_rx) = mpsc::channel::<GlobalPubSubMessage>();

    let bus_helper = match nodo.lock() {
        Ok(n) => BusBroadcastHelper {
            bus: Arc::clone(&bus),
            nodo_id: n.info.id.clone(),
            tabla_nodos: Arc::new(Mutex::new(n.tabla_nodos.clone())),
        },
        Err(poisoned) => {
            let n = poisoned.into_inner();
            n.log_error("Error al obtener lock de nodo para armar bus_helper");
            return;
        }
    };

    start_pubsub_dispatcher(Arc::clone(&registry), global_pub_rx, Some(bus_helper));

    let counter = Arc::new(AtomicUsize::new(1));

    iniciar_backup_periodico(Arc::clone(&nodo));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let client_id = counter.fetch_add(1, Ordering::Relaxed);

                let nodo_clonado = Arc::clone(&nodo);
                let registry_clonado = Arc::clone(&registry);
                let pub_tx_clonado = global_pub_tx.clone();
                let bus_clonado = Arc::clone(&bus);

                if let Ok(nodo_guard) = nodo.lock() {
                    let info = &nodo_guard.info;
                    nodo_guard.log_important(&format!(
                        "Cliente #{} conectado al nodo {}:{} (ID: {}). Rol: {}",
                        client_id,
                        info.ip,
                        info.puerto_clientes,
                        info.id,
                        if info.es_master { "MASTER" } else { "REPLICA" }
                    ));
                }

                thread::spawn(move || {
                    manejar_cliente(
                        stream,
                        nodo_clonado,
                        registry_clonado,
                        pub_tx_clonado,
                        client_id,
                        bus_clonado,
                    );
                });
            }
            Err(e) => {
                if let Ok(n) = nodo.lock() {
                    n.log_error(&format!("Error aceptando conexión: {}", e));
                }
            }
        }
    }
}

fn manejar_cliente(
    mut stream: TcpStream,
    nodo: Arc<Mutex<Nodo>>,
    registry: Arc<PubSubRegistry>,
    global_pub_tx: mpsc::Sender<GlobalPubSubMessage>,
    client_id: usize,
    bus: Arc<ClusterBus>,
) {
    let (write_tx, write_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();

    let mut writer = match stream.try_clone() {
        Ok(w) => w,
        Err(e) => {
            if let Ok(n) = nodo.lock().map_err(|e| e.into_inner()) {
                n.log_error(&format!(
                    "Error clonando stream para cliente {}: {}",
                    client_id, e
                ));
            }
            return;
        }
    };

    thread::spawn(move || {
        for msg in write_rx {
            if writer.write_all(msg.as_bytes()).is_err() {
                break;
            }
        }
    });

    let user_db = match nodo.lock() {
        Ok(nodo) => nodo.user_db.clone(),
        Err(poisoned_node) => poisoned_node.into_inner().user_db.clone(),
    };

    let logger = match nodo.lock() {
        Ok(n) => n.get_logger(),
        Err(e) => {
            e.into_inner()
                .log_error("No se pudo obtener logger para handshake");
            return;
        }
    };

    if handle_handshake(&mut stream, &write_tx, user_db, &logger).is_err() {
        return;
    }

    if let Ok(nodo_guard) = nodo.lock().map_err(|e| e.into_inner()) {
        nodo_guard.log_important(&format!(
            "Cliente #{} autenticado y listo para operar en nodo {}",
            client_id, nodo_guard.info.id
        ));
    }

    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    let cmd = match &elem {
                        Element::List(items) => match &items.first() {
                            Some(Element::RedisString(s)) => s.to_uppercase(),
                            _ => "".to_string(),
                        },
                        _ => "".to_string(),
                    };

                    let reply = if let Some(pubsub_handler) = get_pubsub_handler(cmd.clone()) {
                        if let Ok(nodo_guard) = nodo.lock() {
                            let mut ps_ctx = PubSubContext {
                                client_id,
                                write_tx: &write_tx,
                                global_pub_tx: &global_pub_tx,
                                registry: &registry,
                                my_channels: &mut my_channels,
                                my_patterns: &mut my_patterns,
                                bus: &bus,
                                nodo_id: &nodo_guard.info.id,
                                tabla_nodos: &nodo_guard.tabla_nodos,
                            };
                            pubsub_handler(&elem, nodo_guard.db.clone(), &mut ps_ctx)
                        } else {
                            Element::ErrorType("INTERNAL ERROR".into())
                        }
                    } else {
                        new_command_handler(&elem, &nodo, &bus)
                    };

                    let out = serialize_element(&reply);
                    if write_tx.send(out).is_err() {
                        return;
                    }
                }
            }
            Err(e) => {
                if let Ok(n) = nodo.lock().map_err(|e| e.into_inner()) {
                    n.log_error(&format!("Error leyendo del stream: {}", e));
                }
                break;
            }
        }
    }
}

fn handle_handshake(
    stream: &mut TcpStream,
    write_tx: &mpsc::Sender<String>,
    user_db: UserDatabase,
    logger: &Sender<Event>,
) -> Result<String, Error> {
    let mut buffer = Vec::<u8>::new();
    let mut tmp = [0u8; 512];

    loop {
        let n = match stream.read(&mut tmp) {
            Ok(0) => return Err(Error::ConnectionClosed),
            Ok(n) => n,
            Err(_) => return Err(Error::ConnectionLost),
        };
        buffer.extend_from_slice(&tmp[..n]);

        if let Ok(Some(elem)) = parse_element(&mut buffer) {
            return if let Element::RedisString(linea) = elem {
                let parts: Vec<&str> = linea.split_whitespace().collect();
                let (user, pass) = match parts.as_slice() {
                    ["HELLO", "AUTH", u, p] => (u, p),
                    _ => {
                        let _ = write_tx.send("-ERR bad handshake format\r\n".into());
                        return Err(Error::BadHandshakeFormat);
                    }
                };

                match user_db.verify_password(user, pass) {
                    Ok(_) => {
                        let _ = write_tx.send("+OK\r\n".into());
                        let _ = logger.send(Event::Important(format!(
                            "Se registró el usuario '{}'",
                            user
                        )));
                        Ok(user.to_string())
                    }
                    Err(e) => {
                        let _ = write_tx.send("-ERR invalid password\r\n".into());
                        let _ = logger.send(Event::ErrorEvent(format!(
                            "Handshake fallido para '{}': {}",
                            user, e
                        )));
                        Err(e)
                    }
                }
            } else {
                let _ = write_tx.send("-ERR bad handshake format\r\n".into());
                Err(Error::BadHandshakeFormat)
            };
        }
    }
}

pub fn start_pubsub_dispatcher(
    registry: Arc<PubSubRegistry>,
    rx: mpsc::Receiver<GlobalPubSubMessage>,
    bus_helper: Option<BusBroadcastHelper>,
) {
    thread::spawn(move || {
        for (channel, message) in rx {
            registry.dispatch(&channel, &message);

            if let Some(helper) = &bus_helper {
                let msg = Mensaje::PubSubForward {
                    channel: channel.clone(),
                    message: message.clone(),
                };

                match helper.tabla_nodos.lock() {
                    Ok(tabla) => {
                        helper.bus.broadcast(&helper.nodo_id, &tabla, &msg);
                    }
                    Err(e) => {
                        let _ = helper.bus.logger.send(Event::ErrorEvent(format!(
                            "[PubSubDispatcher] Error al hacer lock de tabla_nodos: {}",
                            e
                        )));
                    }
                }
            }
        }
    });
}


