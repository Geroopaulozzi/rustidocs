use std::time::Instant;

#[derive(Clone, Debug)]
pub struct NodoInfo {
    pub id: String,
    pub ip: String,
    pub puerto_clientes: u16,
    pub puerto_cluster: u16,
    pub es_master: bool,
    pub esta_caido: bool,
    pub ultimo_ping: Instant,
}

impl NodoInfo {
    pub fn new(id: &str, ip: &str, puerto_clientes: u16, puerto_cluster: u16, es_master: bool) -> Self {
        NodoInfo {
            id: id.to_string(),
            ip: ip.to_string(),
            puerto_clientes,
            puerto_cluster,
            es_master,
            esta_caido: false,
            ultimo_ping: Instant::now(),
        }
    }
}
