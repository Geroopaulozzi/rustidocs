use crate::cluster::mensaje_tipo::*;
use crate::cluster::nodo_info::NodoInfo;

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
        reemplaza_a: String,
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
    FailoverAuthRequest {
        from_id: String,
        master_id: String,
        epoch: u64,
        config_epoch: u64,
        repl_offset: u64,
    },
    FailoverAuthAck {
        from_id: String,
        epoch: u64,
    },
    PubSubForward {
        channel: String,
        message: String,
    },
    ElectionStarted {
        epoch: u64,
        candidate_id: String,
    },
}

impl Mensaje {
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
            Mensaje::FailoverPromote { from, reemplaza_a } => {
                buf.push(FAILOVER_PROMOTE);
                buf.extend(from.to_bytes());
                buf.extend(string_to_bytes(reemplaza_a));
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
            Mensaje::FailoverAuthRequest {
                from_id,
                master_id,
                epoch,
                config_epoch,
                repl_offset,
            } => {
                buf.push(FAILOVER_AUTH_REQUEST);
                buf.extend(string_to_bytes(from_id));
                buf.extend(string_to_bytes(master_id));
                buf.extend(epoch.to_le_bytes());
                buf.extend(config_epoch.to_le_bytes());
                buf.extend(repl_offset.to_le_bytes());
            }
            Mensaje::FailoverAuthAck { from_id, epoch } => {
                buf.push(FAILOVER_AUTH_ACK);
                buf.extend(string_to_bytes(from_id));
                buf.extend(epoch.to_le_bytes());
            }
            Mensaje::PubSubForward { channel, message } => {
                buf.push(PUBSUB_FORWARD);
                buf.extend(string_to_bytes(channel));
                buf.extend(string_to_bytes(message));
            }
            Mensaje::ElectionStarted {
                epoch,
                candidate_id,
            } => {
                buf.push(ELECTION_STARTED);
                buf.extend(epoch.to_le_bytes());
                buf.extend(string_to_bytes(candidate_id));
            }
        }
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<Self, String> {
        if buf.is_empty() {
            return Err("Buffer vacío".into());
        }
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
                    buf.get(offset..offset + 4)
                        .ok_or("Faltan bytes para cantidad")?
                        .try_into()
                        .map_err(|_| "Error de conversión en cantidad")?,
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
                let (from, used1) = NodoInfo::from_bytes(&buf[offset..])?;
                offset += used1;
                let (reemplaza_a, _) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::FailoverPromote { from, reemplaza_a })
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
                let count_bytes = buf
                    .get(offset..offset + 4)
                    .ok_or("Buffer corto en ASSIGN_SLOTS")?;
                let cantidad =
                    u32::from_le_bytes(count_bytes.try_into().map_err(|_| "Error slots")?) as usize;
                offset += 4;
                let mut slots = Vec::with_capacity(cantidad);
                for _ in 0..cantidad {
                    let slot_bytes = buf
                        .get(offset..offset + 2)
                        .ok_or("Faltan bytes para slot")?;
                    let slot = u16::from_le_bytes(slot_bytes.try_into().map_err(|_| "Error slot")?);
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
            FAILOVER_AUTH_REQUEST => {
                let (from_id, used1) = string_from_bytes(&buf[offset..])?;
                offset += used1;
                let (master_id, used2) = string_from_bytes(&buf[offset..])?;
                offset += used2;

                let epoch = read_u64(buf, &mut offset)?;
                let config_epoch = read_u64(buf, &mut offset)?;
                let repl_offset = read_u64(buf, &mut offset)?;

                Ok(Mensaje::FailoverAuthRequest {
                    from_id,
                    master_id,
                    epoch,
                    config_epoch,
                    repl_offset,
                })
            }
            FAILOVER_AUTH_ACK => {
                let (from_id, used1) = string_from_bytes(&buf[offset..])?;
                offset += used1;
                let epoch = read_u64(buf, &mut offset)?;
                Ok(Mensaje::FailoverAuthAck { from_id, epoch })
            }
            PUBSUB_FORWARD => {
                let (chan, used1) = string_from_bytes(&buf[offset..])?;
                offset += used1;
                let (msg, _used2) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::PubSubForward {
                    channel: chan,
                    message: msg,
                })
            }
            ELECTION_STARTED => {
                let epoch = read_u64(buf, &mut offset)?;
                let (candidate_id, _) = string_from_bytes(&buf[offset..])?;
                Ok(Mensaje::ElectionStarted {
                    epoch,
                    candidate_id,
                })
            }
            _ => Err(format!("Tipo de mensaje desconocido: {tipo}", )),
        }
    }
}

// Helpers
fn string_to_bytes(s: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend((s.len() as u32).to_le_bytes());
    buf.extend(s.as_bytes());
    buf
}

fn string_from_bytes(buf: &[u8]) -> Result<(String, usize), String> {
    if buf.len() < 4 {
        return Err("Buffer muy corto para leer longitud".into());
    }
    let len = u32::from_le_bytes(
        buf.get(0..4)
            .ok_or("No hay bytes suficientes para longitud")?
            .try_into()
            .map_err(|_| "Error al convertir longitud")?,
    ) as usize;

    if buf.len() < 4 + len {
        return Err(format!(
            "Se esperaban {} bytes para string, pero hay {}",
            len,
            buf.len() - 4
        ));
    }

    let s = String::from_utf8(buf[4..4 + len].to_vec())
        .map_err(|e| format!("No es UTF-8 válido: {e}"))?;
    Ok((s, 4 + len))
}

fn read_u64(buf: &[u8], offset: &mut usize) -> Result<u64, String> {
    let bytes = buf
        .get(*offset..*offset + 8)
        .ok_or("Buffer muy corto para leer u64")?;
    let val = u64::from_le_bytes(bytes.try_into().map_err(|_| "Error u64")?);
    *offset += 8;
    Ok(val)
}
