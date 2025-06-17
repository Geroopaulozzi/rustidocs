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
    pub estado: Estado,
    pub ultimo_ping: Instant,
    pub repl_offset: u64,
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
            estado: Estado::Active,
            ultimo_ping: Instant::now(),
            repl_offset: 0,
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
            // Solo soportamos IPv4 en este TP
            buf.extend(&Ipv4Addr::LOCALHOST.octets());
        }

        buf.extend(self.puerto_clientes.to_le_bytes());
        buf.extend(self.puerto_cluster.to_le_bytes());
        buf.push(self.es_master as u8);
        // No serializamos estado, ultimo_ping, repl_offset
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<(Self, usize), String> {
        let mut offset = 0;

        let len_id = u32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;

        let id = String::from_utf8(buf[offset..offset + len_id].to_vec())
            .map_err(|_| "Error parseando id como UTF-8")?;
        offset += len_id;

        let ip = IpAddr::V4(Ipv4Addr::new(
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ));
        offset += 4;

        let puerto_clientes = u16::from_le_bytes(buf[offset..offset + 2].try_into().unwrap());
        offset += 2;

        let puerto_cluster = u16::from_le_bytes(buf[offset..offset + 2].try_into().unwrap());
        offset += 2;

        let es_master = buf[offset] != 0;
        offset += 1;

        Ok((
            NodoInfo {
                id,
                ip,
                puerto_clientes,
                puerto_cluster,
                es_master,
                estado: Estado::Active,
                ultimo_ping: Instant::now(),
                repl_offset: 0,
            },
            offset,
        ))
    }
}
