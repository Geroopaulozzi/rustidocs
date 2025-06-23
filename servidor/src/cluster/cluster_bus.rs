use crate::cluster::bus::Mensaje;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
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
                                        Mensaje::VoteFail { voter_id, target_id } => {
                                            // println!(
                                            //     "[ClusterBus] {} recibió VOTE_FAIL: {} → {}",
                                            //     self_id_clon, voter_id, target_id
                                            // );
                                        }
                                        Mensaje::Ping { from, .. } => {
                                            // println!("[ClusterBus] {} recibió PING de {}", self_id_clon, from.id);
                                        }
                                        Mensaje::Pong { from } => {
                                            // println!("[ClusterBus]  {} recibió PONG de {}", self_id_clon, from.id);
                                        }
                                        Mensaje::Fail { id_nodo_fallido } => {
                                            println!(
                                                "[ClusterBus] {} recibió FAIL: {}",
                                                self_id_clon, id_nodo_fallido
                                            );
                                        }
                                        Mensaje::Meet(info) => {
                                            // println!("[ClusterBus]  {} recibió MEET de {}", self_id_clon, info.id);
                                        }
                                        Mensaje::AssignSlots(slots) => {
                                            // println!(
                                            //     "[ClusterBus]  {} recibió ASSIGN_SLOTS ({} slots)",
                                            //     self_id_clon,
                                            //     slots.len()
                                            // );
                                        }
                                        Mensaje::AssignReplica {
                                            replica_id,
                                            master_id,
                                        } => {
                                            // println!(
                                            //     "[ClusterBus]  {} recibió ASSIGN_REPLICA: {} → {}",
                                            //     self_id_clon, replica_id, master_id
                                            // );
                                        }
                                        Mensaje::FailoverPromote { from, reemplaza_a} => {
                                            println!(
                                                "[ClusterBus] {} recibió PROMOTE de {}",
                                                self_id_clon, from.id
                                            );
                                        }
                                        Mensaje::ReplicaSet { clave, valor } => {
                                            // println!(
                                            //     "[ClusterBus]  {} recibió REPLICA_SET: {} = {}",
                                            //     self_id_clon, clave, valor
                                            // );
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
    

    /// Envía un mensaje a un nodo conocido.
    pub fn enviar_a(&self, id_peer: &str, mensaje: &Mensaje) {
        if let Ok(conexiones) = self.conexiones.lock() {
            if let Some(stream_arc) = conexiones.get(id_peer) {
                match stream_arc.lock() {
                    Ok(mut stream) => {
                        // println!(
                        //     "hasta aca llego"
                        // );
                        let data = mensaje.to_bytes();
                        let len = (data.len() as u32).to_le_bytes();
                        if let Err(e) = stream.write_all(&len) {
                            // eprintln!(
                            //     "[{}] Error al escribir len a {}: {}",
                            //     self.id, id_peer, e
                            // );
                            return;
                        }
                        if let Err(e) = stream.write_all(&data) {
                            // eprintln!(
                            //     "[{}] Error al escribir mensaje a {}: {}",
                            //     self.id, id_peer, e
                            // );
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[{}] Error al hacer lock del stream para {}: {:?}",
                            self.id, id_peer, e
                        );
                    }
                }
            } else {
                eprintln!("[{}] No hay conexión activa con {}", self.id, id_peer);
            }
        } else {
            eprintln!("[{}] Error al hacer lock de conexiones", self.id);
        }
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
    pub fn broadcast(&self, origen_id: &str, mensaje: &Mensaje) {
        // Clonamos las claves afuera del lock
        let destinos: Vec<String> = match self.conexiones.lock() {
            Ok(conexiones) => conexiones
                .keys()
                .filter(|k| *k != origen_id)
                .cloned()
                .collect(),
            Err(_) => {
                eprintln!("[{}] Error al hacer lock de conexiones", self.id);
                return;
            }
        };
    
        // Ya sin el lock: podemos usar enviar_a tranquilamente
        for peer_id in destinos {
            self.enviar_a(&peer_id, mensaje);
        }
    }
    
    
}
