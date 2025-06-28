use crate::cluster::bus::Mensaje;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::cluster::nodo_info::{Estado, NodoInfo};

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
            let self_id = self.id.clone(); //  Clonamos el ID para moverlo al thread
    
            thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let manejador_clon = Arc::clone(&manejador);
                    let self_id_clon = self_id.clone(); // <- lo usamos adentro de cada conexión
    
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
                                        Mensaje::VoteFail { .. } => {
                                        }
                                        Mensaje::Ping { .. } => {
                                        }
                                        Mensaje::Pong { .. } => {
                                        }
                                        Mensaje::Fail { id_nodo_fallido } => {
                                            println!(
                                                "[ClusterBus] {} recibió FAIL: {}",
                                                self_id_clon, id_nodo_fallido
                                            );
                                        }
                                        Mensaje::Meet(..) => {
                                        }
                                        Mensaje::AssignSlots(..) => {
                                        }
                                        Mensaje::AssignReplica { .. } => {
                                        }
                                        Mensaje::FailoverPromote { from, .. } => {
                                            println!(
                                                "[ClusterBus] {} recibió PROMOTE de {}",
                                                self_id_clon, from.id
                                            );
                                        }
                                        Mensaje::ReplicaSet { .. } => {
                                        }
                                    }
                                    manejador_clon(mensaje);
                                }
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
            eprintln!("couldn't clone listener");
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
                stream
                    .set_nonblocking(true)
                    .unwrap_or_else(|_| eprintln!("No se pudo setear non-blocking para {}", direccion));
    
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
    fn remover_conexion(&self, id: &str) {
        if let Ok(mut conexiones) = self.conexiones.lock() {
            if conexiones.remove(id).is_some() {
                eprintln!("[ClusterBus] Se removió la conexión con {}", id);
            }
        }
    }

    pub fn enviar_a(&self, id_peer: &str, mensaje: &Mensaje) -> Result<(), String> {
        let conexiones = self.conexiones.lock()
            .map_err(|e| format!("Error al hacer lock de conexiones: {}", e))?;

        let stream_arc = match conexiones.get(id_peer) {
            Some(s) => s.clone(), // clonamos para liberar el lock antes
            None => return Err(format!("No hay conexión activa con {}", id_peer)),
        };
        drop(conexiones); // liberamos el lock antes de operar sobre el stream

        let mut stream = stream_arc.lock()
            .map_err(|e| format!("Error al hacer lock del stream para {}: {:?}", id_peer, e))?;

        let data = mensaje.to_bytes();
        let len = (data.len() as u32).to_le_bytes();

        // Intentamos escribir el largo
        if let Err(e) = stream.write_all(&len) {
            if e.kind() == std::io::ErrorKind::BrokenPipe {
                self.remover_conexion(id_peer);
            } else {
                eprintln!(
                    "[ClusterBus] Error al escribir len a {}: {} (no removiendo conexión)",
                    id_peer, e
                );
            }
            return Err(format!("Error al escribir len a {}: {}", id_peer, e));
        }

        // Intentamos escribir el mensaje
        if let Err(e) = stream.write_all(&data) {
            if e.kind() == std::io::ErrorKind::BrokenPipe {
                self.remover_conexion(id_peer);
            } else {
                eprintln!(
                    "[ClusterBus] Error al escribir mensaje a {}: {} (no removiendo conexión)",
                    id_peer, e
                );
            }
            return Err(format!("Error al escribir mensaje a {}: {}", id_peer, e));
        }

        Ok(())
    }

    
    
    pub fn imprimir_conexiones_activas(&self) {
        if let Ok(conexiones) = self.conexiones.lock() {
            println!(
                "[ClusterBus] Conexiones activas desde nodo {}:",
                self.id
            );
            for (peer_id, _) in conexiones.iter() {
                println!(" Conectado con: {}", peer_id);
            }
        } else {
            eprintln!("[ClusterBus] Error al hacer lock de conexiones");
        }
    }

    /// Broadcast manual: enviar a todos los conectados excepto al propio.


    /// Broadcast manual: enviar a todos los conectados excepto al propio y a nodos marcados como FAIL por el origen.
    pub fn broadcast(
        &self,
        origen_id: &str,
        tabla_origen: &HashMap<String, NodoInfo>,
        mensaje: &Mensaje,
    ) {
        let conexiones_guard = match self.conexiones.lock() {
            Ok(c) => c,
            Err(_) => {
                eprintln!("[{}] Error al hacer lock de conexiones", self.id);
                return;
            }
        };

        let destinos: Vec<String> = conexiones_guard
            .keys()
            .filter(|k| {
                *k != origen_id
                    && tabla_origen.get(*k).map_or(false, |info| {
                    info.estado == Estado::Active && !info.envio_fail
                })
            })
            .cloned()
            .collect();

        drop(conexiones_guard); // liberamos el lock

        for peer_id in destinos {
            if let Err(e) = self.enviar_a(&peer_id, mensaje) {
                eprintln!("[{}] Error al hacer broadcast con {}: {}", self.id, peer_id, e);
            }
        }
    }



}
