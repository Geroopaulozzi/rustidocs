/// Módulo que implementa el servidor TCP de un nodo del cluster Redis.
///
/// Este servidor se encarga de aceptar conexiones entrantes de clientes, manejar
/// comandos Redis (incluyendo Pub/Sub), e iniciar el mecanismo de backup y restauración
/// de datos. Además, despacha mensajes publicados en canales globales a todos los
/// suscriptores registrados.
use crate::cluster::backup::{iniciar_backup_periodico, restaurar_backup_desde_archivo};
use crate::cluster::new_command_handler::new_command_handler;
use crate::cluster::nodo::Nodo;
use crate::redis_commands::pubsub::{PubSubContext, PubSubRegistry, get_pubsub_handler};
use common::element::Element;
use common::parser::parse_element;
use common::serializer::serialize_element;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::sync::mpsc::Sender;
use std::thread;
use common::errors::Error;
use crate::server_logger::Event;
use crate::user_db::UserDatabase;

type GlobalPubSubMessage = (String, String);

/// Inicia el servidor TCP para aceptar conexiones de clientes en el nodo.
/// - Restaura backup inicial y lanza el backup periódico.
/// - Lanza un thread por cada cliente conectado.
/// - Lanza el dispatcher global para mensajes Pub/Sub.
pub fn iniciar_tcp_server(nodo: Arc<Mutex<Nodo>>, puerto: u16, registry: Arc<PubSubRegistry>) {
    let addr = format!("0.0.0.0:{}", puerto);
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Error al bindear servidor TCP en {}: {}", addr, e);
            return;
        }
    };

    let nodo_id = if let Ok(nodo_guard) = nodo.lock() {
        nodo_guard.info.id.clone()
    } else {
        eprintln!("Error al obtener lock de nodo al iniciar servidor TCP");
        return;
    };

    println!("[{}] Servidor TCP escuchando en {}", nodo_id, addr);

    let (global_pub_tx, global_pub_rx) = mpsc::channel::<GlobalPubSubMessage>();
    start_pubsub_dispatcher(Arc::clone(&registry), global_pub_rx);

    let counter = Arc::new(AtomicUsize::new(1));

    let archivo = format!("{}_ultimo.bkp", nodo_id);
    restaurar_backup_desde_archivo(Arc::clone(&nodo), &archivo);
    iniciar_backup_periodico(Arc::clone(&nodo), 3600);

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let client_id = counter.fetch_add(1, Ordering::Relaxed);

                let nodo_clonado = Arc::clone(&nodo);
                let registry_clonado = Arc::clone(&registry);
                let pub_tx_clonado = global_pub_tx.clone();

                if let Ok(nodo_guard) = nodo.lock() {
                    let info = &nodo_guard.info;
                    println!(
                        "[{}] Cliente #{} conectado al nodo {}:{} (ID: {}). Rol: {}",
                        info.id,
                        client_id,
                        info.ip,
                        info.puerto_clientes,
                        info.id,
                        if nodo_guard.info.es_master {
                            "MASTER"
                        } else {
                            "REPLICA"
                        }
                    );
                }
                thread::spawn(move || {
                    manejar_cliente(
                        stream,
                        nodo_clonado,
                        registry_clonado,
                        pub_tx_clonado,
                        client_id,
                    );
                });
            }
            Err(e) => eprintln!("Error aceptando conexión: {}", e),
        }
    }
}


fn aceptar_handshake(){

}
/// Maneja la conexión de un cliente Redis.
/// - Lee comandos RESP desde el stream TCP.
/// - Determina si se trata de un comando Pub/Sub o regular.
/// - Ejecuta el comando y envía la respuesta al cliente.
fn manejar_cliente(
    mut stream: TcpStream,
    nodo: Arc<Mutex<Nodo>>,
    registry: Arc<PubSubRegistry>,
    global_pub_tx: mpsc::Sender<GlobalPubSubMessage>,
    client_id: usize,
) {
   
    let (write_tx, write_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();
    let logger = {nodo.lock().unwrap().get_logger_sender()};
    
    let mut writer = match stream.try_clone() {
        Ok(w) => w,
        Err(e) => {
            eprintln!("Error clonando stream para cliente {}: {}", client_id, e);
            return;
        }
    };

    // Thread para escribir respuestas al cliente
    thread::spawn(move || {
        for msg in write_rx {
            if writer.write_all(msg.as_bytes()).is_err() {
                break;
            }
        }
    });
    
    let user_db = match nodo.lock() {
        Ok(nodo) => nodo.user_db.clone(),
        Err(poisoned_node) => poisoned_node.into_inner().user_db.clone()
    };

    if let Err(_) = handle_handshake(&mut stream, &write_tx, user_db, logger) {
        return;                         
    }

    let mut buffer = Vec::new();
    let mut tmp = [0u8; 512];

    loop {
        match stream.read(&mut tmp) {
            Ok(0) => break, // conexión cerrada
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
                        let mut ps_ctx = PubSubContext {
                            client_id,
                            write_tx: &write_tx,
                            global_pub_tx: &global_pub_tx,
                            registry: &registry,
                            my_channels: &mut my_channels,
                            my_patterns: &mut my_patterns,
                        };
                        if let Ok(n) = nodo.lock() {
                            pubsub_handler(&elem, n.db.clone(), &mut ps_ctx)
                        } else {
                            eprintln!("Error obteniendo lock de nodo en pubsub handler");
                            Element::ErrorType("INTERNAL ERROR".into())
                        }
                    } else {
                        new_command_handler(&elem, &nodo, client_id)
                    };

                    let out = serialize_element(&reply);
                    if write_tx.send(out).is_err() {
                        return;
                    }
                }
            }
            Err(e) => {
                eprintln!("Error leyendo del stream: {}", e);
                break;
            }
        }
    }
}

fn handle_handshake(
    stream: &mut TcpStream,
    write_tx: &mpsc::Sender<String>,
    user_db: UserDatabase,
    logger: Sender<Event>
) -> Result<String, Error> {
    let mut buffer = Vec::<u8>::new();
    let mut tmp = [0u8; 512];

    loop {
        // leer hasta tener un Element completo
        let n = match stream.read(&mut tmp) {
            Ok(0) => return Err(Error::ConnectionClosed),          
            Ok(n) => n,
            Err(_) => return Err(Error::ConnectionLost),
        };
        buffer.extend_from_slice(&tmp[..n]);

        if let Ok(Some(elem)) = parse_element(&mut buffer) {
            if let Element::RedisString(linea) = elem {
                let parts: Vec<&str> = linea.split_whitespace().collect();
                let (user, pass) = match parts.as_slice() {
                    ["HELLO", "AUTH", u, p] => (u, p),
                    _ => {
                        let _ = write_tx.send("-ERR bad handshake format\r\n".into());
                        return Err(Error::BadHandshakeFormat);
                    }
                };
                let verify_result = user_db.verify_password(user, pass);
                if verify_result.is_ok() {
                    let _ = write_tx.send("+OK\r\n".into());
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    return Ok(user.to_string());
                } else {
                    let _ = write_tx.send("-ERR invalid password\r\n".into());
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    _ =logger.send(Event::ErrorEvent("loggeado".to_string()));
                    return Err(verify_result.unwrap_err()); //esto en si retorna el valor de "error" dentro de la funcion, pero no es un unwrap, sino que devuelve el commmon::error que es un tipo que generamos nosotros, sirve para manejar el error, por ende, no es un unwrap per se
                }
            } else {
                let _ = write_tx.send("-ERR bad handshake format\r\n".into());
                return Err(Error::BadHandshakeFormat);
            }
        }
    }
}

/// Despacha mensajes publicados globalmente a todos los suscriptores de Pub/Sub.
/// Este thread se mantiene activo durante toda la vida del servidor TCP.
fn start_pubsub_dispatcher(registry: Arc<PubSubRegistry>, rx: mpsc::Receiver<GlobalPubSubMessage>) {
    thread::spawn(move || {
        for (channel, message) in rx {
            registry.dispatch(&channel, &message);
        }
    });
}
