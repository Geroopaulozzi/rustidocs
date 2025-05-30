use std::net::IpAddr;
use std::time::SystemTime;

#[derive(Debug, Clone, PartialEq)]
pub enum EstadoNodo {
    Ok,
    PFail,
    Fail,
}

#[derive(Debug, Clone)]
pub struct NodoInfo {
    pub id: String,
    pub ip: IpAddr,
    pub puerto: u16,
    pub estado: EstadoNodo,
    pub es_master: bool,
    pub ultima_actualizacion: SystemTime,
}

impl NodoInfo {
    pub fn new(id: String, ip: IpAddr, puerto: u16, es_master: bool) -> Self {
        NodoInfo {
            id,
            ip,
            puerto,
            estado: EstadoNodo::Ok,
            es_master,
            ultima_actualizacion: SystemTime::now(),
        }
    }
}
