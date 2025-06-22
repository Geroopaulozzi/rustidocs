//! Módulo ClusterBus para comunicación internodo en Redis Cluster.
//!
//! Este módulo define la estructura `ClusterBus`, que representa el bus TCP de un nodo del cluster.
//! Permite recibir conexiones entrantes, establecer conexiones salientes con otros nodos, y enviar
//! mensajes serializados usando el protocolo definido en `Mensaje`.
//!
//! Las conexiones son gestionadas mediante `TcpStream` protegidos por `Arc<Mutex<_>>`,
//! y se usa un logger opcional para reportar errores de escritura o conexión.

use crate::cluster::bus::Mensaje;
use crate::server_logger::Event;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread;

/// Estructura que representa el bus TCP de un nodo del cluster.
///
/// Administra conexiones entrantes y salientes, y permite enviar y recibir mensajes codificados
/// mediante el enum `Mensaje`. Cada nodo posee su propio `ClusterBus`.
pub struct ClusterBus {
    /// ID del nodo al que pertenece este bus.
    pub id: String,
    /// Listener TCP para conexiones entrantes de otros nodos.
    pub listener: TcpListener,
    /// Conexiones activas a otros nodos del cluster (id -> stream TCP).
    pub conexiones: Arc<Mutex<HashMap<String, Arc<Mutex<TcpStream>>>>>,
}

impl ClusterBus {
    /// Crea un nuevo bus de cluster escuchando en el puerto TCP especificado.
    ///
    /// # Argumentos
    /// * `id` - Identificador del nodo actual.
    /// * `puerto_cluster` - Puerto TCP para el listener entrante.
    pub fn nuevo(id: String, puerto_cluster: u16) -> Self {
        let listener =
            TcpListener::bind(("0.0.0.0", puerto_cluster)).expect("No pudo bindear puerto");
        ClusterBus {
            id,
            listener,
            conexiones: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Inicia un hilo que acepta conexiones entrantes y escucha mensajes.
    ///
    /// Llama al manejador provisto cada vez que se recibe un mensaje válido.
    ///
    /// # Argumentos
    /// * `manejador` - Función que recibe y procesa cada `Mensaje` recibido.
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

    /// Establece una conexión TCP con otro nodo del cluster.
    ///
    /// Si ya existe una conexión activa con el ID dado, no hace nada.
    ///
    /// # Argumentos
    /// * `id` - ID del nodo destino.
    /// * `direccion` - Dirección en formato `"IP:PORT"`.
    ///
    /// # Errores
    /// Retorna un `Err(String)` si falla el lock o la conexión.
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

    /// Envía un mensaje a un nodo conectado.
    ///
    /// Si la conexión falla o no existe, se reporta el error mediante el logger opcional.
    ///
    /// # Argumentos
    /// * `id_peer` - ID del nodo destino.
    /// * `mensaje` - Mensaje a enviar.
    /// * `logger` - Canal opcional para registrar eventos de error.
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

    /// Envía un mensaje a todos los nodos conectados, excepto el origen.
    ///
    /// Útil para replicación o propagación de eventos en el cluster.
    ///
    /// # Argumentos
    /// * `origen_id` - ID del nodo que origina el mensaje (no se le reenvía).
    /// * `mensaje` - Mensaje a enviar.
    /// * `logger` - Logger para registrar posibles errores.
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
