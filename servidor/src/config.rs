use std::collections::HashMap;
use std::fs;
use std::net::IpAddr;
use std::str::FromStr;

pub struct NodoConfig {
    pub node_id: String,
    pub ip: IpAddr,
    pub puerto_clientes: u16,
    pub puerto_cluster: u16,
    pub es_master: bool,
    pub nodos_conocidos: Vec<(String, IpAddr, u16)>,
}

impl NodoConfig {
    pub fn load(path: &str) -> Result<Self, String> {
        let data = fs::read_to_string(path)
            .map_err(|e| format!("No se pudo leer config {}: {}", path, e))?;

        let mut map = HashMap::new();

        for line in data.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 2 {
                return Err(format!("Línea inválida en config: {}", line));
            }
            map.insert(parts[0].to_string(), parts[1..].join(" "));
        }

        let node_id = map
            .get("node_id")
            .ok_or("`node_id` no especificado")?
            .to_string();

        let ip = IpAddr::from_str(map.get("ip").ok_or("`ip` no especificado")?)
            .map_err(|_| "`ip` inválido")?;

        let puerto_clientes = map
            .get("puerto_clientes")
            .ok_or("`puerto_clientes` no especificado")?
            .parse()
            .map_err(|_| "`puerto_clientes` inválido")?;

        let puerto_cluster = map
            .get("puerto_cluster")
            .ok_or("`puerto_cluster` no especificado")?
            .parse()
            .map_err(|_| "`puerto_cluster` inválido")?;

        let es_master = map
            .get("es_master")
            .ok_or("`es_master` no especificado")?
            .parse::<bool>()
            .map_err(|_| "`es_master` inválido (true/false)")?;

        let mut nodos_conocidos = vec![];

        if let Some(peers) = map.get("nodos_conocidos") {
            for peer in peers.split(',') {
                let datos: Vec<&str> = peer.trim().split(':').collect();
                if datos.len() != 3 {
                    return Err(format!("Formato inválido en nodos_conocidos: {}", peer));
                }
                let peer_id = datos[0].to_string();
                let peer_ip = IpAddr::from_str(datos[1]).map_err(|_| "IP inválida")?;
                let peer_port: u16 = datos[2].parse().map_err(|_| "Puerto inválido")?;
                nodos_conocidos.push((peer_id, peer_ip, peer_port));
            }
        }

        Ok(NodoConfig {
            node_id,
            ip,
            puerto_clientes,
            puerto_cluster,
            es_master,
            nodos_conocidos,
        })
    }
}
