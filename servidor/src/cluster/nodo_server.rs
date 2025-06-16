use crate::cluster::bus::Bus;
use crate::cluster::nodo::Nodo;
use crate::redis_commands::{get_command_handler};
use crate::redis_commands::pubsub::{get_pubsub_handler, PubSubContext, PubSubRegistry};
use common::parser::parse_element;
use common::serializer::serialize_element;
use common::element::Element;
use crc16::{State, XMODEM};

use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, RwLock, mpsc, atomic::{AtomicUsize, Ordering}};
use std::thread;
use std::io::{Read, Write};

type GlobalPubSubMessage = (String, String);

pub fn iniciar_tcp_server(
    nodo: Arc<Mutex<Nodo>>, 
    puerto: u16, 
    bus: Arc<Mutex<Bus>>, 
    registry: Arc<PubSubRegistry>
) {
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

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let client_id = counter.fetch_add(1, Ordering::Relaxed);

                let nodo_clonado = Arc::clone(&nodo);
                let bus_clonado = Arc::clone(&bus); // Simplemente clonamos el Arc
                let registry_clonado = Arc::clone(&registry);
                let pub_tx_clonado = global_pub_tx.clone();

                thread::spawn(move || {
                    manejar_cliente(
                        stream, 
                        nodo_clonado, 
                        bus_clonado, 
                        registry_clonado, 
                        pub_tx_clonado, 
                        client_id
                    );
                });
            }
            Err(e) => eprintln!("Error aceptando conexión: {}", e),
        }
    }
}


fn manejar_cliente(
    mut stream: TcpStream,
    nodo: Arc<Mutex<Nodo>>,
    bus: Arc<Mutex<Bus>>,
    registry: Arc<PubSubRegistry>,
    global_pub_tx: mpsc::Sender<GlobalPubSubMessage>,
    client_id: usize
) {
    let (write_tx, write_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();

    // Clonamos el stream para el thread de escritura, protegemos el unwrap
    let mut writer = match stream.try_clone() {
        Ok(w) => w,
        Err(e) => {
            eprintln!("Error clonando stream para cliente {}: {}", client_id, e);
            return;
        }
    };

    // Thread escritor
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
            Ok(0) => break, // conexión cerrada
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    let cmd = match &elem {
                        Element::List(items) => match &items.get(0) {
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
                            pubsub_handler(&elem, Arc::new(RwLock::new(n.db.clone())), &mut ps_ctx)
                        } else {
                            eprintln!("Error obteniendo lock de nodo en pubsub handler");
                            Element::ErrorType("INTERNAL ERROR".into())
                        }
                    } else if let Some(cmd_handler) = get_command_handler(cmd.clone()) {
                        let (clave, slot_mio) = extraer_slot(&elem, &nodo);
                        if !slot_mio {
                            generar_moved(&nodo, &clave)
                        } else {
                            if let Ok(n) = nodo.lock() {
                                cmd_handler(&elem, Arc::new(RwLock::new(n.db.clone())), dummy_logger(), client_id)
                            } else {
                                eprintln!("Error obteniendo lock de nodo en command handler");
                                Element::ErrorType("INTERNAL ERROR".into())
                            }
                        }
                    } else {
                        Element::ErrorType("ERR unknown command".into())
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


fn extraer_slot(elem: &Element, nodo: &Arc<Mutex<Nodo>>) -> (String, bool) {
    if let Element::List(items) = elem {
        if items.len() >= 2 {
            if let Element::RedisString(clave) = &items[1] {
                let slot = State::<XMODEM>::calculate(clave.as_bytes()) % 16384;
                let nodo_guard = nodo.lock().unwrap();
                return (clave.clone(), nodo_guard.slots.contains(&(slot as u16)));
            }
        }
    }
    ("".to_string(), true)
}

fn generar_moved(nodo: &Arc<Mutex<Nodo>>, clave: &str) -> Element {
    let slot = State::<XMODEM>::calculate(clave.as_bytes()) % 16384;
    let nodo_guard = nodo.lock().unwrap();
    Element::ErrorType(format!(
        "MOVED {} {}:{}",
        slot,
        nodo_guard.info.ip,
        nodo_guard.info.puerto_clientes
    ))
}

fn start_pubsub_dispatcher(registry: Arc<PubSubRegistry>, rx: mpsc::Receiver<GlobalPubSubMessage>) {
    thread::spawn(move || {
        for (channel, message) in rx {
            registry.dispatch(&channel, &message);
        }
    });
}

// Agrego esto para no integrar logger aun e ir integrando de a poco
fn dummy_logger() -> mpsc::Sender<Event> {
    let (_tx, _rx) = mpsc::channel();
    _tx
}

use crate::server_logger::Event;
