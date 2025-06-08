use std::net::IpAddr;
use std::str::FromStr;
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
            ip: ip,
            puerto_clientes,
            puerto_cluster,
            es_master,
            estado: Estado::Active,
            ultimo_ping: Instant::now(),
            repl_offset: 0,
        }
    }
}

#[test]

fn test_nuevo_nodo_info() {
    // Arrange
    let id = "abc123".to_string();
    let ip_str = "127.0.0.1";
    let ip = IpAddr::from_str(ip_str).unwrap(); // Parseo del string a IpAddr
    let puerto = 7000;

    // Act
    let nodo_info = NodoInfo::new(&id, ip, puerto, puerto + 10000, true);

    // Assert
    assert_eq!(nodo_info.id, id);
    assert_eq!(nodo_info.ip, ip); // Comparás IpAddr con IpAddr
    assert_eq!(nodo_info.puerto_cluster, puerto + 10000);
    assert_eq!(nodo_info.estado, Estado::Active);
    assert_eq!(nodo_info.es_master, true);
}
