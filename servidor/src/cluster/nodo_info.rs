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
        }
    }
}

#[test]

fn test_nuevo_nodo_info() {
    // Arrange
    let id = "abc123".to_string();
    let ip_str = "127.0.0.1";
    let ip: IpAddr = ip_str.parse().unwrap();
    let puerto = 7000;

    // Act
    let nodo_info = NodoInfo::new(&id, ip, puerto, puerto + 10000, true);

    // Assert
    assert_eq!(nodo_info.id, id);
    assert_eq!(nodo_info.ip, ip); // Comparás IpAddr con IpAddr
    assert_eq!(nodo_info.puerto_cluster, puerto + 10000);
    assert_eq!(nodo_info.estado, Estado::Active);
    assert!(nodo_info.es_master);
}
