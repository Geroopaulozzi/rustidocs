use crate::cluster::nodo_info::NodoInfo;
use std::collections::HashMap;
use std::sync::mpsc::Sender;

#[derive(Clone, Debug)]
pub enum Mensaje {
    // Se usa para dar a conocer un nodo manualmente
    Meet(NodoInfo),
    // Gossip: incluye nodo emisor y otros conocidos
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
}

/// Bus de mensajes entre nodos del cluster.
/// Guarda los canales de envío de cada nodo identificado por su ID.
pub struct Bus {
    pub txs: HashMap<String, Sender<Mensaje>>,
}

impl Bus {
    /// Crea un nuevo bus sin nodos registrados
    pub fn new() -> Self {
        Bus {
            txs: HashMap::new(),
        }
    }

    /// Registra un nodo en el bus, guardando su canal de envío
    pub fn registrar_nodo(&mut self, id: &str, tx: Sender<Mensaje>) {
        self.txs.insert(id.to_string(), tx);
    }

    /// Envía un mensaje a un nodo específico por su ID
    pub fn enviar_a(&self, destino_id: &str, mensaje: Mensaje) {
        if let Some(tx) = self.txs.get(destino_id) {
            let _ = tx.send(mensaje);
        }
    }

    /// Envía un mensaje a todos los nodos menos al origen
    pub fn broadcast(&self, origen_id: &str, mensaje: Mensaje) {
        for (id, tx) in &self.txs {
            if id != origen_id {
                let _ = tx.send(mensaje.clone());
            }
        }
    }

    pub fn clone_bus(&self) -> Self {
        Bus {
            txs: self.txs.clone(), // Solo clona Senders
        }
    }
}
impl Default for Bus {
    fn default() -> Self {
        Self::new()
    }
}
