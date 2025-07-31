use std::net::{IpAddr, Ipv4Addr};
use std::str::FromStr;
use std::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Estado {
    Active,
    Pfail,
    Fail,
}

#[derive(Clone, Debug, PartialEq, Eq)]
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
    pub config_epoch: u64, // NUEVO CAMPO
}

impl NodoInfo {
    pub fn new(
        id: &str,
        ip_original: IpAddr,
        puerto_clientes: u16,
        puerto_cluster: u16,
        es_master: bool,
    ) -> Self {
        // 🔁 Si estamos en Docker, usar el `id` como hostname (e.g., "nodo_3")
        let ip = if Self::corriendo_en_docker() {
            // Convertir el `id` (como "nodo_3") a un tipo IpAddr válido usando resolución DNS posterior
            match IpAddr::from_str(id) {
                Ok(parsed_ip) => parsed_ip,
                Err(_) => {
                    ip_original
                }
            }
        } else {
            ip_original
        };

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
            config_epoch: 0,
        }
    }

    fn corriendo_en_docker() -> bool {
        std::env::var("EN_DOCKER").unwrap_or_default() == "1"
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

        buf.extend((self.slots.len() as u32).to_le_bytes());
        for slot in &self.slots {
            buf.extend(slot.to_le_bytes());
        }

        buf.extend(self.config_epoch.to_le_bytes()); // serializar config_epoch

        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Result<(Self, usize), String> {
        let mut offset = 0;

        let len_id = read_u32(buf, &mut offset)? as usize;
        let id = {
            let slice = buf
                .get(offset..offset + len_id)
                .ok_or("Buffer muy corto para id")?;
            let s = String::from_utf8(slice.to_vec())
                .map_err(|e| format!("id no es UTF-8 válido: {e}"))?;
            offset += len_id;
            s
        };

        let ip_bytes = buf
            .get(offset..offset + 4)
            .ok_or("Buffer muy corto para IP")?;
        let ip = IpAddr::V4(Ipv4Addr::new(
            ip_bytes[0],
            ip_bytes[1],
            ip_bytes[2],
            ip_bytes[3],
        ));
        offset += 4;

        let puerto_clientes = read_u16(buf, &mut offset)?;
        let puerto_cluster = read_u16(buf, &mut offset)?;
        let es_master = read_bool(buf, &mut offset)?;
        let tiene_master = read_bool(buf, &mut offset)?;

        let master_id = if tiene_master {
            Some(read_string(buf, &mut offset)?)
        } else {
            None
        };

        let cant_slots = read_u32(buf, &mut offset)? as usize;
        let mut slots = Vec::with_capacity(cant_slots);
        for _ in 0..cant_slots {
            let slot = read_u16(buf, &mut offset)?;
            slots.push(slot);
        }

        let config_epoch = read_u64(buf, &mut offset)?; // leer config_epoch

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
                config_epoch,
            },
            offset,
        ))
    }
}

fn read_u16(buf: &[u8], offset: &mut usize) -> Result<u16, String> {
    let bytes = buf
        .get(*offset..*offset + 2)
        .ok_or("Buffer muy corto para u16")?;
    let val = u16::from_le_bytes(bytes.try_into().map_err(|_| "Error en conversión u16")?);
    *offset += 2;
    Ok(val)
}

fn read_u32(buf: &[u8], offset: &mut usize) -> Result<u32, String> {
    let bytes = buf
        .get(*offset..*offset + 4)
        .ok_or("Buffer muy corto para u32")?;
    let val = u32::from_le_bytes(bytes.try_into().map_err(|_| "Error en conversión u32")?);
    *offset += 4;
    Ok(val)
}

fn read_u64(buf: &[u8], offset: &mut usize) -> Result<u64, String> {
    let bytes = buf
        .get(*offset..*offset + 8)
        .ok_or("Buffer muy corto para u64")?;
    let val = u64::from_le_bytes(bytes.try_into().map_err(|_| "Error en conversión u64")?);
    *offset += 8;
    Ok(val)
}

fn read_bool(buf: &[u8], offset: &mut usize) -> Result<bool, String> {
    let byte = *buf.get(*offset).ok_or("Buffer muy corto para bool")?;
    *offset += 1;
    Ok(byte != 0)
}

fn read_string(buf: &[u8], offset: &mut usize) -> Result<String, String> {
    let len = read_u32(buf, offset)? as usize;
    let slice = buf
        .get(*offset..*offset + len)
        .ok_or("Buffer muy corto para string")?;
    let s = String::from_utf8(slice.to_vec()).map_err(|e| format!("String inválido: {e}"))?;
    *offset += len;
    Ok(s)
}
