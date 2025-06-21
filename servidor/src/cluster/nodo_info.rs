use std::net::{IpAddr, Ipv4Addr};
use std::time::Instant;

#[derive(Clone, Debug, PartialEq)]
pub enum Estado {
    Active,
    Pfail,
    Fail,
}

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

        // ✅ Serializar slots
        buf.extend((self.slots.len() as u32).to_le_bytes());
        for slot in &self.slots {
            buf.extend(slot.to_le_bytes());
        }

        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<(Self, usize), String> {
        let mut offset = 0;

        if buf.len() < offset + 4 {
            return Err("Buffer muy corto para len_id".to_string());
        }
        let len_id = u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;

        if buf.len() < offset + len_id {
            return Err("Buffer muy corto para id".to_string());
        }
        let id = String::from_utf8(buf[offset..offset + len_id].to_vec())
            .map_err(|e| format!("id no es UTF-8 válido: {e}"))?;
        offset += len_id;

        if buf.len() < offset + 4 {
            return Err("Buffer muy corto para IP".to_string());
        }
        let ip = IpAddr::V4(Ipv4Addr::new(
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ));
        offset += 4;

        if buf.len() < offset + 2 {
            return Err("Buffer muy corto para puerto_clientes".to_string());
        }
        let puerto_clientes = u16::from_le_bytes(buf[offset..offset + 2].try_into().unwrap());
        offset += 2;

        if buf.len() < offset + 2 {
            return Err("Buffer muy corto para puerto_cluster".to_string());
        }
        let puerto_cluster = u16::from_le_bytes(buf[offset..offset + 2].try_into().unwrap());
        offset += 2;

        if buf.len() < offset + 1 {
            return Err("Buffer muy corto para es_master".to_string());
        }
        let es_master = buf[offset] != 0;
        offset += 1;

        if buf.len() < offset + 1 {
            return Err("Buffer muy corto para tiene_master".to_string());
        }
        let tiene_master = buf[offset] != 0;
        offset += 1;

        let master_id = if tiene_master {
            if buf.len() < offset + 4 {
                return Err("Buffer muy corto para len_m".to_string());
            }
            let len_m = u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
            offset += 4;

            if buf.len() < offset + len_m {
                return Err("Buffer muy corto para master_id".to_string());
            }
            let m_id = String::from_utf8(buf[offset..offset + len_m].to_vec())
                .map_err(|e| format!("master_id no es UTF-8 válido: {e}"))?;
            offset += len_m;
            Some(m_id)
        } else {
            None
        };

        // ✅ Deserializar slots
        if buf.len() < offset + 4 {
            return Err("Buffer muy corto para cantidad de slots".to_string());
        }
        let cant_slots = u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;

        let mut slots = Vec::with_capacity(cant_slots);
        for _ in 0..cant_slots {
            if buf.len() < offset + 2 {
                return Err("Buffer muy corto para slot individual".to_string());
            }
            let slot = u16::from_le_bytes(buf[offset..offset + 2].try_into().unwrap());
            offset += 2;
            slots.push(slot);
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
