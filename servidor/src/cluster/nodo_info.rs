//! Módulo `nodo_info`: representa la información esencial sobre un nodo del Redis Cluster.
//!
//! `NodoInfo` contiene los metadatos necesarios para la identificación, comunicación,
//! replicación y estado de un nodo dentro del cluster. Esta estructura se utiliza en
//! protocolos de descubrimiento, gossip y failover.
//!
//! Soporta serialización binaria (`to_bytes`) y deserialización segura (`from_bytes`).

use std::net::{IpAddr, Ipv4Addr};
use std::time::Instant;

/// Estado actual del nodo, usado para control de fallos en el cluster.
#[derive(Clone, Debug, PartialEq)]
pub enum Estado {
    /// Nodo activo y funcional.
    Active,
    /// Nodo sospechado de estar caído (pre-fail).
    Pfail,
    /// Nodo confirmado como caído.
    Fail,
}

/// Información pública de un nodo del cluster.
///
/// Esta estructura contiene:
/// - ID del nodo.
/// - Dirección IP y puertos de comunicación.
/// - Rol del nodo (master/replica).
/// - Slots hash que administra.
/// - Estado y replicación.
#[derive(Clone, Debug)]
pub struct NodoInfo {
    pub id: String,
    pub ip: IpAddr,
    pub puerto_clientes: u16,
    pub puerto_cluster: u16,
    pub es_master: bool,
    pub master_id: Option<String>,
    pub estado: Estado,
    pub ultimo_ping: Instant,
    pub repl_offset: u64,
    pub slots: Vec<u16>,
    pub envio_fail: bool,
}

impl NodoInfo {
    /// Crea una nueva instancia de `NodoInfo`.
    ///
    /// # Argumentos
    /// * `id` - Identificador único del nodo.
    /// * `ip` - Dirección IP del nodo.
    /// * `puerto_clientes` - Puerto TCP de clientes.
    /// * `puerto_cluster` - Puerto TCP de comunicación entre nodos.
    /// * `es_master` - Indica si el nodo es un master.
    pub fn new(
        id: &str,
        ip: IpAddr,
        puerto_clientes: u16,
        puerto_cluster: u16,
        es_master: bool,
    ) -> Self {
        NodoInfo {
            id: id.to_string(),
            ip,
            puerto_clientes,
            puerto_cluster,
            es_master,
            master_id: None,
            estado: Estado::Active,
            ultimo_ping: Instant::now(),
            repl_offset: 0,
            slots: Vec::new(),
            envio_fail: false,
        }
    }

    /// Serializa el `NodoInfo` a un vector de bytes.
    ///
    /// El formato incluye:
    /// - ID del nodo (longitud + contenido).
    /// - IP en formato IPv4 (4 bytes).
    /// - Puertos de cliente y cluster (2 bytes c/u).
    /// - Flag de master (1 byte).
    /// - `master_id` opcional (flag + string).
    /// - Cantidad de slots y su lista (u32 + lista de u16).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();

        let id_bytes = self.id.as_bytes();
        buf.extend((id_bytes.len() as u32).to_le_bytes());
        buf.extend(id_bytes);

        if let IpAddr::V4(ipv4) = self.ip {
            buf.extend(&ipv4.octets());
        } else {
            buf.extend(&Ipv4Addr::LOCALHOST.octets());
        }

        buf.extend(self.puerto_clientes.to_le_bytes());
        buf.extend(self.puerto_cluster.to_le_bytes());
        buf.push(self.es_master as u8);

        match &self.master_id {
            Some(master_id) => {
                buf.push(1);
                let m_bytes = master_id.as_bytes();
                buf.extend((m_bytes.len() as u32).to_le_bytes());
                buf.extend(m_bytes);
            }
            None => {
                buf.push(0);
            }
        }

        buf.extend((self.slots.len() as u32).to_le_bytes());
        for slot in &self.slots {
            buf.extend(slot.to_le_bytes());
        }

        buf
    }

    /// Deserializa un `NodoInfo` desde un slice de bytes.
    ///
    /// Devuelve una tupla con la instancia deserializada y la cantidad de bytes utilizados.
    ///
    /// # Errores
    /// Retorna `Err(String)` si el buffer es muy corto o tiene datos inválidos.
    pub fn from_bytes(buf: &[u8]) -> Result<(Self, usize), String> {
        let mut offset = 0;

        fn leer_u32(buf: &[u8], offset: &mut usize) -> Result<u32, String> {
            if buf.len() < *offset + 4 {
                return Err("Buffer muy corto para leer u32".into());
            }
            let val = u32::from_le_bytes(
                buf[*offset..*offset + 4]
                    .try_into()
                    .map_err(|_| "Error convirtiendo u32".to_string())?,
            );
            *offset += 4;
            Ok(val)
        }

        fn leer_u16(buf: &[u8], offset: &mut usize) -> Result<u16, String> {
            if buf.len() < *offset + 2 {
                return Err("Buffer muy corto para leer u16".into());
            }
            let val = u16::from_le_bytes(
                buf[*offset..*offset + 2]
                    .try_into()
                    .map_err(|_| "Error convirtiendo u16".to_string())?,
            );
            *offset += 2;
            Ok(val)
        }

        fn leer_u8(buf: &[u8], offset: &mut usize) -> Result<u8, String> {
            if buf.len() < *offset + 1 {
                return Err("Buffer muy corto para leer u8".into());
            }
            let val = buf[*offset];
            *offset += 1;
            Ok(val)
        }

        fn leer_string(buf: &[u8], offset: &mut usize) -> Result<String, String> {
            let len = leer_u32(buf, offset)? as usize;
            if buf.len() < *offset + len {
                return Err("Buffer muy corto para leer string".into());
            }
            let s = String::from_utf8(buf[*offset..*offset + len].to_vec())
                .map_err(|e| format!("UTF-8 inválido: {e}"))?;
            *offset += len;
            Ok(s)
        }

        let id = leer_string(buf, &mut offset)?;

        if buf.len() < offset + 4 {
            return Err("Buffer muy corto para IP".into());
        }
        let ip = IpAddr::V4(Ipv4Addr::new(
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ));
        offset += 4;

        let puerto_clientes = leer_u16(buf, &mut offset)?;
        let puerto_cluster = leer_u16(buf, &mut offset)?;
        let es_master = leer_u8(buf, &mut offset)? != 0;
        let tiene_master = leer_u8(buf, &mut offset)? != 0;

        let master_id = if tiene_master {
            Some(leer_string(buf, &mut offset)?)
        } else {
            None
        };

        let cant_slots = leer_u32(buf, &mut offset)? as usize;
        let mut slots = Vec::with_capacity(cant_slots);
        for _ in 0..cant_slots {
            slots.push(leer_u16(buf, &mut offset)?);
        }

        Ok((
            NodoInfo {
                id,
                ip,
                puerto_clientes,
                puerto_cluster,
                es_master,
                master_id,
                estado: Estado::Active,
                ultimo_ping: Instant::now(),
                repl_offset: 0,
                slots,
                envio_fail: false,
            },
            offset,
        ))
    }
}
