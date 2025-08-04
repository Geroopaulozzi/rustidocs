use crate::cluster::bus::Mensaje;
use crate::cluster::nodo_info::{Estado, NodoInfo};
use crate::server_logger::Event;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex, mpsc::Sender};
use std::thread;
use std::time::{Duration, Instant};

pub struct ClusterBus {
    pub id: String,
    pub listener: TcpListener,
    pub conexiones: Arc<Mutex<HashMap<String, Arc<Mutex<TcpStream>>>>>,
    pub logger: Sender<Event>,
    pub inicio: Instant,
}

impl ClusterBus {
    pub fn nuevo(id: String, puerto_cluster: u16, logger: Sender<Event>) -> Self {
        let listener =
            TcpListener::bind(("0.0.0.0", puerto_cluster)).expect("No pudo bindear puerto");
        ClusterBus {
            id,
            listener,
            conexiones: Arc::new(Mutex::new(HashMap::new())),
            logger,
            inicio: Instant::now(),
        }
    }

    pub fn iniciar_escucha(&self, manejador: Arc<dyn Fn(Mensaje) + Send + Sync + 'static>) {
        if let Ok(listener) = self.listener.try_clone() {
            let self_id = self.id.clone();
            let logger = self.logger.clone();

            thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let manejador_clon = Arc::clone(&manejador);
                    let self_id_clon = self_id.clone();
                    let logger_clon = logger.clone();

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
                                Ok(mensaje) => {
                                    match &mensaje {
                                        Mensaje::Fail { id_nodo_fallido } => {
                                            let _ = logger_clon.send(Event::Information(format!(
                                                "[ClusterBus] {} recibió FAIL: {}",
                                                self_id_clon, id_nodo_fallido
                                            )));
                                        }
                                        Mensaje::FailoverPromote { from, .. } => {
                                            let _ = logger_clon.send(Event::Important(format!(
                                                "[ClusterBus] {} recibió PROMOTE de {}",
                                                self_id_clon, from.id
                                            )));
                                        }
                                        _ => {}
                                    }
                                    manejador_clon(mensaje);
                                }
                                Err(err) => {
                                    let _ = logger_clon.send(Event::ErrorEvent(format!(
                                        "Error deserializando mensaje: {}",
                                        err
                                    )));
                                    break;
                                }
                            }
                        }
                    });
                }
            });
        } else {
            let _ = self
                .logger
                .send(Event::ErrorEvent("couldn't clone listener".into()));
        }
    }

    pub fn conectar_a(&self, id: &str, direccion: &str) -> Result<(), String> {
        let mut conexiones = match self.conexiones.lock() {
            Ok(c) => c,
            Err(_) => {
                let _ = self.logger.send(Event::ErrorEvent(format!(
                    "[{}] Error al hacer lock de conexiones",
                    self.id
                )));
                return Err(format!("[{}] Error al hacer lock de conexiones", self.id));
            }
        };

        if conexiones.contains_key(id) {
            return Ok(());
        }

        // Nuevo bloque para resolver hostnames
        let mut addrs = match direccion.to_socket_addrs() {
            Ok(a) => a,
            Err(e) => {
                let msg = format!(
                    "[{}] Error resolviendo dirección {}: {}",
                    self.id, direccion, e
                );
                let _ = self.logger.send(Event::ErrorEvent(msg.clone()));
                return Err(msg);
            }
        };

        let socket = match addrs.next() {
            Some(s) => s,
            None => {
                let msg = format!(
                    "[{}] No se pudo resolver ningún SocketAddr para {}",
                    self.id, direccion
                );
                let _ = self.logger.send(Event::ErrorEvent(msg.clone()));
                return Err(msg);
            }
        };

        match TcpStream::connect(socket) {
            Ok(stream) => {
                stream.set_nonblocking(true).unwrap_or_else(|_| {
                    let _ = self.logger.send(Event::ErrorEvent(format!(
                        "No se pudo setear non-blocking para {}",
                        direccion
                    )));
                });
                // Agregar timeouts para evitar cuelgues al morir el otro nodo
                let timeout = Duration::from_secs(1);
                if let Err(e) = stream.set_read_timeout(Some(timeout)) {
                    let _ = self.logger.send(Event::ErrorEvent(format!(
                        "[{}] No se pudo setear read_timeout para {}: {}",
                        self.id, direccion, e
                    )));
                }
                if let Err(e) = stream.set_write_timeout(Some(timeout)) {
                    let _ = self.logger.send(Event::ErrorEvent(format!(
                        "[{}] No se pudo setear write_timeout para {}: {}",
                        self.id, direccion, e
                    )));
                }

                conexiones.insert(id.to_string(), Arc::new(Mutex::new(stream)));

                let _ = self.logger.send(Event::Information(format!(
                    "[{}] Conexión establecida con nodo {} en {}",
                    self.id, id, direccion
                )));

                Ok(())
            }
            Err(e) => {
                let msg = format!("[{}] Error conectando a {}: {}", self.id, id, e);

                // solo loguea como error si pasaron más de 10 segundos
                if self.inicio.elapsed().as_secs() > 10 {
                    let _ = self.logger.send(Event::ErrorEvent(msg.clone()));
                } else {
                    let _ = self.logger.send(Event::Information(msg.clone()));
                }

                Err(msg)
            }
        }
    }

    fn remover_conexion(&self, id: &str) {
        if let Ok(mut conexiones) = self.conexiones.lock() {
            if conexiones.remove(id).is_some() {
                let _ = self.logger.send(Event::Information(format!(
                    "[ClusterBus] Se removió la conexión con {}",
                    id
                )));
            }
        }
    }

    pub fn enviar_a(&self, id_peer: &str, mensaje: &Mensaje) -> Result<(), String> {
        let conexiones = self
            .conexiones
            .lock()
            .map_err(|e| format!("Error al hacer lock de conexiones: {}", e))?;

        let stream_arc = match conexiones.get(id_peer) {
            Some(s) => s.clone(),
            None => return Err(format!("No hay conexión activa con {}", id_peer)),
        };
        drop(conexiones);

        let mut stream = stream_arc
            .lock()
            .map_err(|e| format!("Error al hacer lock del stream para {}: {:?}", id_peer, e))?;

        let data = mensaje.to_bytes();
        let len = (data.len() as u32).to_le_bytes();

        if let Err(e) = stream.write_all(&len) {
            if e.kind() == std::io::ErrorKind::BrokenPipe {
                self.remover_conexion(id_peer);
            } else {
                let _ = self.logger.send(Event::ErrorEvent(format!(
                    "[ClusterBus] Error al escribir len a {}: {}",
                    id_peer, e
                )));
            }
            return Err(format!("Error al escribir len a {}: {}", id_peer, e));
        }

        if let Err(e) = stream.write_all(&data) {
            if e.kind() == std::io::ErrorKind::BrokenPipe {
                self.remover_conexion(id_peer);
            } else {
                let _ = self.logger.send(Event::ErrorEvent(format!(
                    "[ClusterBus] Error al escribir mensaje a {}: {}",
                    id_peer, e
                )));
            }
            return Err(format!("Error al escribir mensaje a {}: {}", id_peer, e));
        }

        Ok(())
    }

    pub fn imprimir_conexiones_activas(&self) {
        if let Ok(conexiones) = self.conexiones.lock() {
            let _ = self.logger.send(Event::Information(format!(
                "[ClusterBus] Conexiones activas desde nodo {}:",
                self.id
            )));
            for (peer_id, _) in conexiones.iter() {
                let _ = self
                    .logger
                    .send(Event::Information(format!(" Conectado con: {}", peer_id)));
            }
        } else {
            let _ = self.logger.send(Event::ErrorEvent(
                "[ClusterBus] Error al hacer lock de conexiones".to_string(),
            ));
        }
    }

    pub fn broadcast(
        &self,
        origen_id: &str,
        tabla_origen: &HashMap<String, NodoInfo>,
        mensaje: &Mensaje,
    ) {
        let conexiones_guard = match self.conexiones.lock() {
            Ok(c) => c,
            Err(_) => {
                let _ = self.logger.send(Event::ErrorEvent(format!(
                    "[{}] Error al hacer lock de conexiones",
                    self.id
                )));
                return;
            }
        };

        let destinos: Vec<String> = conexiones_guard
            .keys()
            .filter(|k| {
                *k != origen_id
                    && tabla_origen
                        .get(*k)
                        .is_some_and(|info| info.estado == Estado::Active && !info.envio_fail)
            })
            .cloned()
            .collect();

        drop(conexiones_guard);

        for peer_id in destinos {
            if let Err(e) = self.enviar_a(&peer_id, mensaje) {
                let _ = self.logger.send(Event::ErrorEvent(format!(
                    "[{}] Error al hacer broadcast con {}: {}",
                    self.id, peer_id, e
                )));
            }
        }
    }

    pub fn esta_conectado(&self, id: &str) -> bool {
        if let Ok(conexiones) = self.conexiones.lock() {
            conexiones.contains_key(id)
        } else {
            false
        }
    }
}
