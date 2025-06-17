use crate::cluster::bus::Mensaje;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

pub struct ClusterBus {
    pub id: String,
    pub listener: TcpListener,
    pub conexiones: Arc<Mutex<HashMap<String, TcpStream>>>,
}

impl ClusterBus {
    pub fn nuevo(id: String, puerto_cluster: u16) -> Self {
        let listener = TcpListener::bind(("0.0.0.0", puerto_cluster)).expect("No pudo bindear puerto");
        ClusterBus {
            id,
            listener,
            conexiones: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Arranca el listener de mensajes entrantes en un thread separado.
    /// Cada vez que llega un mensaje completo, lo despacha al manejador recibido.
    pub fn iniciar_escucha(&self, manejador: Arc<dyn Fn(Mensaje) + Send + Sync + 'static>) {
        let listener = self.listener.try_clone().unwrap();
        let conexiones = Arc::clone(&self.conexiones);

        thread::spawn(move || {
            for stream in listener.incoming() {
                if let Ok(mut stream) = stream {
                    let manejador_clon = Arc::clone(&manejador);
                    let conexiones_clon: Arc<Mutex<HashMap<String, TcpStream>>> = Arc::clone(&conexiones);

                    thread::spawn(move || {
                        loop {
                            let mut len_buf = [0u8; 4];
                            if stream.read_exact(&mut len_buf).is_err() {
                                break;
                            }
                            let len = u32::from_le_bytes(len_buf);
                            let mut data = vec![0u8; len as usize];
                            if stream.read_exact(&mut data).is_err() {
                                break;
                            }
                            match Mensaje::from_bytes(&data) {
                                Ok(mensaje) => manejador_clon(mensaje),
                                Err(err) => {
                                    eprintln!("Error deserializando mensaje: {}", err);
                                    break;
                                }
                            }
                        }
                    });
                }
            }
        });
    }

    /// Intenta abrir conexión a otro nodo por dirección IP:PORT.
    pub fn conectar_a(&self, id_peer: &str, direccion: &str) {
        if let Ok(stream) = TcpStream::connect(direccion) {
            stream.set_nodelay(true).unwrap();
            self.conexiones.lock().unwrap().insert(id_peer.to_string(), stream);
            println!("[{}] Conectado a {}", self.id, id_peer);
        } else {
            eprintln!("[{}] Error conectando a {}", self.id, id_peer);
        }
    }

    /// Envía un mensaje a un nodo conocido.
    pub fn enviar_a(&self, id_peer: &str, mensaje: &Mensaje) {
        if let Some(stream) = self.conexiones.lock().unwrap().get_mut(id_peer) {
            let data = mensaje.to_bytes();
            let len = (data.len() as u32).to_le_bytes();
            if stream.write_all(&len).is_ok() {
                let _ = stream.write_all(&data);
            }
        } else {
            eprintln!("[{}] No hay conexión activa con {}", self.id, id_peer);
        }
    }

    /// Broadcast manual: enviar a todos los conectados excepto al propio.
    pub fn broadcast(&self, origen_id: &str, mensaje: &Mensaje) {
        for (peer_id, _) in self.conexiones.lock().unwrap().iter() {
            if peer_id != origen_id {
                self.enviar_a(peer_id, mensaje);
            }
        }
    }
}
