use crate::cluster::bus::Mensaje;
use crate::server_logger::Event;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread;

pub struct ClusterBus {
    pub id: String,
    pub listener: TcpListener,
    pub conexiones: Arc<Mutex<HashMap<String, Arc<Mutex<TcpStream>>>>>,
}

impl ClusterBus {
    pub fn nuevo(id: String, puerto_cluster: u16) -> Self {
        let listener =
            TcpListener::bind(("0.0.0.0", puerto_cluster)).expect("No pudo bindear puerto");
        ClusterBus {
            id,
            listener,
            conexiones: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Arranca el listener de mensajes entrantes en un thread separado.
    pub fn iniciar_escucha(&self, manejador: Arc<dyn Fn(Mensaje) + Send + Sync + 'static>) {
        if let Ok(listener) = self.listener.try_clone() {
            thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let manejador_clon = Arc::clone(&manejador);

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
            });
        } else {
            eprintln!("couldnt clone listener");
        }
    }

    /// Intenta abrir conexión a otro nodo por dirección IP:PORT.
    pub fn conectar_a(&self, id: &str, direccion: &str) -> Result<(), String> {
        let mut conexiones = match self.conexiones.lock() {
            Ok(c) => c,
            Err(_) => return Err(format!("[{}] Error al hacer lock de conexiones", self.id)),
        };

        if conexiones.contains_key(id) {
            return Ok(()); // ya conectado
        }

        match TcpStream::connect(direccion) {
            Ok(stream) => {
                stream.set_nonblocking(true).unwrap_or_else(|_| {
                    eprintln!("No se pudo setear non-blocking para {}", direccion)
                });

                conexiones.insert(id.to_string(), Arc::new(Mutex::new(stream)));

                println!(
                    "[{}] Conexión establecida con nodo {} en {}",
                    self.id, id, direccion
                );

                Ok(())
            }
            Err(e) => Err(format!("[{}] Error conectando a {}: {}", self.id, id, e)),
        }
    }

    /// Envía un mensaje a un nodo conocido.
    pub fn enviar_a(&self, id_peer: &str, mensaje: &Mensaje, logger: Option<Sender<Event>>) {
        if let Ok(conexiones) = self.conexiones.lock() {
            if let Some(stream_arc) = conexiones.get(id_peer) {
                match stream_arc.lock() {
                    Ok(mut stream) => {
                        let data = mensaje.to_bytes();
                        let len = (data.len() as u32).to_le_bytes();
                        if let Err(e) = stream.write_all(&len) {
                            if let Some(logger) = logger {
                                _ = logger.send(Event::ErrorEvent(format!(
                                    "[{}] Error escribiendo longitud a {}: {:?}",
                                    self.id, id_peer, e
                                )));
                            }
                        } else if let Err(e) = stream.write_all(&data) {
                            if let Some(logger) = logger {
                                _ = logger.send(Event::ErrorEvent(format!(
                                    "[{}] Error escribiendo datos a {}: {:?}",
                                    self.id, id_peer, e
                                )));
                            }
                        }
                    }
                    Err(e) => {
                        if let Some(logger) = logger {
                            _ = logger.send(Event::ErrorEvent(format!(
                                "[{}] Error al hacer lock del stream para {}: {:?}",
                                self.id, id_peer, e
                            )));
                        }
                    }
                }
            } else if let Some(logger) = logger {
                _ = logger.send(Event::ErrorEvent(format!(
                    "[{}] No hay conexión activa con {}",
                    self.id, id_peer
                )));
            }
        } else if let Some(logger) = logger {
            _ = logger.send(Event::ErrorEvent(format!(
                "[{}] Error al hacer lock de conexiones",
                self.id
            )));
        }
    }

    /// Broadcast manual: enviar a todos los conectados excepto al propio.
    pub fn broadcast(&self, origen_id: &str, mensaje: &Mensaje, logger: Sender<Event>) {
        if let Ok(conexiones) = self.conexiones.lock() {
            for (peer_id, _) in conexiones.iter() {
                if peer_id != origen_id {
                    self.enviar_a(peer_id, mensaje, Some(logger.clone()));
                }
            }
        }
    }
}
