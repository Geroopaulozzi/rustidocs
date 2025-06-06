use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream, IpAddr};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;
use std::sync::atomic::{AtomicUsize, Ordering};
use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::{NodoInfo, Estado};

pub fn iniciar_cluster_bus(puerto: u16, nodo: Arc<Mutex<Nodo>>, listos: Arc<AtomicUsize>) {
    let listener = match TcpListener::bind(("127.0.0.1", puerto)) {
        Ok(l) => {
            let nombre_nodo = nodo.lock()
                .map(|n| n.info.id.clone())
                .unwrap_or_else(|_| "?".to_string());
    
            println!("[BUS] Nodo {} escuchando en {}", nombre_nodo, puerto);
            l
        },
        Err(e) => {
            eprintln!("[BUS] Error al bindear el puerto {}: {}", puerto, e);
            return;
        }
    };

    // 🔁 Marcamos que este nodo ya levantó su bus
    listos.fetch_add(1, Ordering::SeqCst);
    println!("[BUS] ✅ Nodo activo en {}", puerto);

    // 🧠 Acá empieza el loop para manejar conexiones entrantes entre nodos
    for stream in listener.incoming() {
        if let Ok(stream) = stream {
            let nodo_clon = Arc::clone(&nodo);
            thread::spawn(move || {
                manejar_stream(stream, nodo_clon);
            });
        }
    }
}

fn manejar_stream(mut stream: TcpStream, nodo: Arc<Mutex<Nodo>>) {
    let mut reader = BufReader::new(&stream);
    let mut buffer = String::new();

    if let Ok(_) = reader.read_line(&mut buffer) {
        let msg = buffer.trim().to_string();
        let mi_id = nodo.lock().unwrap().info.id.clone();
        println!("[{}] Recibido: {}", mi_id, msg);

        if msg.starts_with("PING") {
            let partes: Vec<&str> = msg.split_whitespace().collect();
            if partes.len() == 2 {
                let id_remoto = partes[1].to_string();

                // actualiza último ping
                let mut nodo_guardado = nodo.lock().unwrap();
                if let Some(estado) = nodo_guardado.tabla_nodos.get_mut(&id_remoto) {
                    estado.ultimo_ping = Instant::now();
                    estado.estado = Estado::Active;
                    println!("[{}] Ping actualizado para {}", mi_id, id_remoto);
                }
            }

            let _ = stream.write_all(format!("PONG {}\n", mi_id).as_bytes());

        } else if msg.starts_with("MEET") {
            let partes: Vec<&str> = msg.split_whitespace().collect();
            if partes.len() == 5 {
                let id = partes[1].to_string();
                let ip: IpAddr = partes[2].parse().unwrap_or("127.0.0.1".parse().unwrap());
                let puerto_clientes = partes[3].parse().unwrap_or(6379);
                let puerto_cluster = partes[4].parse().unwrap_or(16379);

                let info = NodoInfo {
                    id: id.clone(),
                    ip,
                    puerto_clientes,
                    puerto_cluster,
                    es_master: true,
                    estado: Estado::Active,
                    ultimo_ping: Instant::now(),
                };

                let mut nodo_guardado = nodo.lock().unwrap();
                nodo_guardado.tabla_nodos.insert(id.clone(), info);
                println!("[{}] Nodo {} agregado vía MEET", mi_id, id);

                let _ = stream.write_all(format!("MEET_ACK {}\n", mi_id).as_bytes());
            }
        }
    }
}
