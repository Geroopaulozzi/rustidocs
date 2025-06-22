//! Módulo de definición y serialización de mensajes entre nodos del Redis Cluster.
//!
//! Este módulo define el enum `Mensaje` con todas las variantes de mensajes posibles
//! que se intercambian entre nodos del cluster para sincronización, detección de fallos,
//! replicación, y asignación de slots.
//!
//! Además, se proveen métodos para convertir estos mensajes a bytes (`to_bytes`) y para
//! reconstruirlos desde bytes (`from_bytes`), respetando un protocolo binario simple.

use crate::cluster::mensaje_tipo::*;
use crate::cluster::nodo_info::NodoInfo;

/// Enum de mensajes utilizados para la comunicación internodo.
///
/// Cada variante representa un tipo de mensaje que puede ser enviado por TCP entre nodos del cluster.
///
/// - `Meet` comunica la existencia de un nuevo nodo.
/// - `Ping`/`Pong` se usan para detectar conectividad y compartir estado.
/// - `FailoverPromote` notifica una promoción de réplica a master.
/// - `VoteFail` reporta un voto sobre un nodo considerado en falla.
/// - `ReplicaSet` replica una clave/valor entre nodos.
/// - `AssignSlots` asigna slots hash a un nodo.
/// - `AssignReplica` vincula una réplica a un master.
/// - `Fail` notifica la detección de un nodo fallido.
#[derive(Clone, Debug)]
pub enum Mensaje {
    Meet(NodoInfo),
    Ping {
        from: NodoInfo,
        known_nodes: Vec<NodoInfo>,
    },
    Pong {
        from: NodoInfo,
    },
    FailoverPromote {
        from: NodoInfo,
    },
    VoteFail {
        voter_id: String,
        target_id: String,
    },
    ReplicaSet {
        clave: String,
        valor: String,
    },
    AssignSlots(Vec<u16>),
    AssignReplica {
        replica_id: String,
        master_id: String,
    },
    Fail {
        id_nodo_fallido: String,
    },
}

impl Mensaje {
    /// Serializa un mensaje en un vector de bytes para ser transmitido por TCP.
    ///
    /// Cada tipo de mensaje comienza con un byte que indica el tipo, seguido por
    /// los datos correspondientes a cada variante.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        match self {
            Mensaje::Meet(info) => {
                buf.push(MEET);
                buf.extend(info.to_bytes());
            }
            Mensaje::Ping { from, known_nodes } => {
                buf.push(PING);
                buf.extend(from.to_bytes());
                buf.extend((known_nodes.len() as u32).to_le_bytes());
                for nodo in known_nodes {
                    buf.extend(nodo.to_bytes());
                }
            }
            Mensaje::Pong { from } => {
                buf.push(PONG);
                buf.extend(from.to_bytes());
            }
            Mensaje::FailoverPromote { from } => {
                buf.push(FAILOVER_PROMOTE);
                buf.extend(from.to_bytes());
            }
            Mensaje::VoteFail {
                voter_id,
                target_id,
            } => {
                buf.push(VOTE_FAIL);
                buf.extend(string_to_bytes(voter_id));
                buf.extend(string_to_bytes(target_id));
            }
            Mensaje::ReplicaSet { clave, valor } => {
                buf.push(REPLICA_SET);
                buf.extend(string_to_bytes(clave));
                buf.extend(string_to_bytes(valor));
            }
            Mensaje::AssignSlots(slots) => {
                buf.push(ASSIGN_SLOTS);
                buf.extend((slots.len() as u32).to_le_bytes());
                for slot in slots {
                    buf.extend(slot.to_le_bytes());
                }
            }
            Mensaje::AssignReplica {
                replica_id,
                master_id,
            } => {
                buf.push(ASSIGN_REPLICA);
                buf.extend(string_to_bytes(replica_id));
                buf.extend(string_to_bytes(master_id));
            }
            Mensaje::Fail { id_nodo_fallido } => {
                buf.push(FAIL);
                buf.extend(string_to_bytes(id_nodo_fallido));
            }
        }
        buf
    }

    /// Deserializa un mensaje desde un buffer de bytes.
    ///
    /// Esta función reconstruye la variante adecuada del enum `Mensaje` a partir del
    /// primer byte (tipo) y los datos binarios subsiguientes.
    ///
    /// # Errores
    /// Devuelve `Err(String)` si el buffer está mal formado o contiene un tipo desconocido.
    pub fn from_bytes(buf: &[u8]) -> Result<Self, String> {
        let tipo = buf[0];
        let mut offset = 1;
        match tipo {
            MEET => {
                let (info, _) = NodoInfo::from_bytes(&buf[offset..])?;
                Ok(Mensaje::Meet(info))
            }
            PING => {
                let (from, used) = NodoInfo::from_bytes(&buf[offset..])?;
                offset += used;

                if offset + 4 > buf.len() {
                    return Err("Buffer muy corto para leer cantidad de nodos".into());
                }

                let cantidad = u32::from_le_bytes(
                    buf[offset..offset + 4]
                        .try_into()
                        .map_err(|_| "No se pudo convertir cantidad".to_string())?,
                ) as usize;
                offset += 4;

                let mut known_nodes = Vec::new();
                for _ in 0..cantidad {
                    let (info, used) = NodoInfo::from_bytes(&buf[offset..])?;
                    known_nodes.push(info);
                    offset += used;
                }

                Ok(Mensaje::Ping { from, known_nodes })
            }
            PONG => {
                let (info, _) = NodoInfo::from_bytes(&buf[offset..])?;
                Ok(Mensaje::Pong { from: info })
            }
            FAILOVER_PROMOTE => {
                let (info, _) = NodoInfo::from_bytes(&buf[offset..])?;
                Ok(Mensaje::FailoverPromote { from: info })
            }
            VOTE_FAIL => {
                let (voter_id, used1) = string_from_bytes(&buf[offset..])?;
                offset += used1;
                let (target_id, _) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::VoteFail {
                    voter_id,
                    target_id,
                })
            }
            REPLICA_SET => {
                let (clave, used1) = string_from_bytes(&buf[offset..])?;
                offset += used1;
                let (valor, _) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::ReplicaSet { clave, valor })
            }
            ASSIGN_SLOTS => {
                if offset + 4 > buf.len() {
                    return Err("Buffer muy corto para leer cantidad de slots".to_string());
                }
                let cantidad = u32::from_le_bytes(
                    buf[offset..offset + 4]
                        .try_into()
                        .map_err(|_| "No se pudo convertir cantidad".to_string())?,
                ) as usize;
                offset += 4;

                let mut slots = Vec::with_capacity(cantidad);
                for _ in 0..cantidad {
                    if offset + 2 > buf.len() {
                        return Err("Buffer muy corto para leer slot".to_string());
                    }
                    let slot = u16::from_le_bytes(
                        buf[offset..offset + 2]
                            .try_into()
                            .map_err(|_| "No se pudo convertir slot".to_string())?,
                    );
                    slots.push(slot);
                    offset += 2;
                }
                Ok(Mensaje::AssignSlots(slots))
            }
            ASSIGN_REPLICA => {
                let (replica_id, used1) = string_from_bytes(&buf[offset..])?;
                offset += used1;
                let (master_id, _) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::AssignReplica {
                    replica_id,
                    master_id,
                })
            }
            FAIL => {
                let (id_nodo_fallido, _) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::Fail { id_nodo_fallido })
            }
            _ => Err(format!("Tipo de mensaje desconocido: {}", tipo)),
        }
    }
}

/// Serializa un string a bytes con prefijo de longitud de 4 bytes.
///
/// El formato es: `[longitud: u32][contenido UTF-8]`.
fn string_to_bytes(s: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend((s.len() as u32).to_le_bytes());
    buf.extend(s.as_bytes());
    buf
}

/// Deserializa un string desde un buffer con prefijo de longitud.
///
/// Retorna una tupla `(String, bytes_usados)`, donde `bytes_usados` incluye
/// los 4 bytes de longitud y los bytes del string.
///
/// # Errores
/// Devuelve `Err` si el buffer es muy corto o no contiene un string UTF-8 válido.
fn string_from_bytes(buf: &[u8]) -> Result<(String, usize), String> {
    if buf.len() < 4 {
        return Err("Buffer muy corto para leer longitud".into());
    }
    let len = u32::from_le_bytes(
        buf[0..4]
            .try_into()
            .map_err(|_| "No se pudo convertir la longitud".to_string())?,
    ) as usize;

    if buf.len() < 4 + len {
        return Err(format!(
            "Buffer muy corto: se esperaba string de {} bytes pero hay {}",
            len,
            buf.len() - 4
        ));
    }

    let s = String::from_utf8(buf[4..4 + len].to_vec())
        .map_err(|e| format!("No es UTF-8 válido: {e}"))?;
    Ok((s, 4 + len))
}
