use crate::cluster::nodo::Nodo;
use crate::redis_commands::pubsub::{PubSubContext, PubSubRegistry, get_pubsub_handler};
use common::element::Element;
use common::parser::parse_element;
use common::serializer::serialize_element;
use crate::cluster::new_command_handler::new_command_handler;
use crate::cluster::bus::Bus;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::thread;

type GlobalPubSubMessage = (String, String);

pub fn iniciar_tcp_server(nodo: Arc<Mutex<Nodo>>, puerto: u16, registry: Arc<PubSubRegistry>, bus: Arc<Mutex<Bus>>,) {
    let addr = format!("0.0.0.0:{}", puerto);
    let listener = TcpListener::bind(&addr).expect("Error al bindear servidor TCP");

    println!("[{}] Servidor TCP escuchando en {}", nodo.lock().unwrap().info.id, addr);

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
                let bus_clonado = Arc::clone(&bus);
            
                if let Ok(nodo_guard) = nodo.lock() {
                let info = &nodo_guard.info;
                println!(
                    "[{}] Cliente #{} conectado al nodo {}:{} (ID: {}). Rol: {}",
                    info.id,
                    client_id,
                    info.ip,
                    info.puerto_clientes,
                    info.id,
                    if nodo_guard.info.es_master { "MASTER" } else { "REPLICA" }
                     );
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
            Err(e) => println!("Error aceptando conexión: {}", e),
        }
    }
}

fn manejar_cliente(
    mut stream: TcpStream,
    nodo: Arc<Mutex<Nodo>>,
    registry: Arc<PubSubRegistry>,
    global_pub_tx: mpsc::Sender<GlobalPubSubMessage>,
    client_id: usize,
    bus: Arc<Mutex<Bus>>,
) {
    let (write_tx, write_rx) = mpsc::channel::<String>();
    let mut my_channels = Vec::new();
    let mut my_patterns = Vec::new();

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
            Ok(0) => break,
            Ok(n) => {
                buffer.extend_from_slice(&tmp[..n]);
                while let Ok(Some(elem)) = parse_element(&mut buffer) {
                    println!("[DEBUG] Recibido del cliente: {:?}", elem);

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
                    new_command_handler(&elem, &nodo, &bus)
                };

                    let out = serialize_element(&reply);
                    if let Err(e) = write_tx.send(out) {
                        eprintln!("Client {} send error: {}", client_id, e);
                        continue; // 👈 sigue escuchando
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

// fn extraer_slot(elem: &Element, nodo: &Arc<Mutex<Nodo>>) -> (String, bool) {
//     if let Element::List(items) = elem {
//         if items.len() >= 2 {
//             if let Element::RedisString(clave) = &items[1] {
//                 let slot = State::<XMODEM>::calculate(clave.as_bytes()) % 16384;
//                 let nodo_guard = nodo.lock().unwrap();
//                 return (clave.clone(), nodo_guard.slots.contains(&(slot)));
//             }
//         }
//     }
//     ("".to_string(), true)
// }

// fn generar_moved(nodo: &Arc<Mutex<Nodo>>, clave: &str) -> Element {
//     let slot = State::<XMODEM>::calculate(clave.as_bytes()) % 16384;
//     let nodo_guard = nodo.lock().unwrap();
//     Element::ErrorType(format!(
//         "MOVED {} {}:{}",
//         slot, nodo_guard.info.ip, nodo_guard.info.puerto_clientes
//     ))
// }

fn start_pubsub_dispatcher(registry: Arc<PubSubRegistry>, rx: mpsc::Receiver<GlobalPubSubMessage>) {
    thread::spawn(move || {
        for (channel, message) in rx {
            registry.dispatch(&channel, &message);
        }
    });
}

// Agrego esto para no integrar logger aun e ir integrando de a poco
// fn dummy_logger() -> mpsc::Sender<Event> {
//     let (_tx, _rx) = mpsc::channel();
//     _tx
// }

