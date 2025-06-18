use crate::cluster::nodo_info::NodoInfo;
use crate::infrastructure::Infrastructure;
use crate::redis_commands::pubsub::PubSubRegistry;
use common::errors::Error;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

#[derive(Clone)]
pub struct Nodo {
    pub info: NodoInfo,
    pub replicas: Vec<NodoInfo>,
    pub db: Infrastructure,
    pub slots: Vec<u16>,
    pub tabla_nodos: HashMap<String, NodoInfo>,
    pub votos_recibidos: HashMap<String, HashSet<String>>,
    pub pfail_reportados: HashSet<String>,
    pub pubsub_registry: Arc<PubSubRegistry>,
}

impl Nodo {
    pub fn new(
        id: &str,
        ip: IpAddr,
        puerto_clientes: u16,
        puerto_cluster: u16,
        es_master: bool,
        master_id: Option<String>,
    ) -> Self {
        Nodo {
            info: NodoInfo::new(
                id,
                ip,
                puerto_clientes,
                puerto_cluster,
                es_master,
                master_id,
            ),
            replicas: Vec::new(),
            db: Infrastructure::new(),
            slots: Vec::new(),
            tabla_nodos: HashMap::new(),
            votos_recibidos: HashMap::new(),
            pfail_reportados: HashSet::new(),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
        }
    }

    pub fn new_con_backup(
        id: &str,
        ip: IpAddr,
        puerto_clientes: u16,
        puerto_cluster: u16,
        es_master: bool,
    ) -> Self {
        let db = cargar_backup_infrastructure(id).unwrap_or_else(|_| Infrastructure::new());
        Nodo {
            info: NodoInfo::new(id, ip, puerto_clientes, puerto_cluster, es_master, None),
            replicas: Vec::new(),
            db,
            slots: Vec::new(),
            tabla_nodos: HashMap::new(),
            votos_recibidos: HashMap::new(),
            pfail_reportados: HashSet::new(),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    pub fn set_slots(&mut self, slots: Vec<u16>) {
        self.slots = slots;
    }
}

fn cargar_backup_infrastructure(id: &str) -> Result<Infrastructure, Error> {
    let file_path = format!("{}_ultimo.bkp", id);
    if !Path::new(&file_path).exists() {
        return Err(Error::InvalidPath);
    }

    let mut file = File::open(&file_path).map_err(|_| Error::CouldntReadFile)?;
    Infrastructure::load(&mut file)
}

// #[test]
// fn test_slots_se_asignan_correctamente() {
//     let id = "abc123".to_string();
//     let ip_str = "127.0.0.1";
//     let ip: IpAddr = ip_str.parse().unwrap();
//     let puerto = 7000;
//     let slots = vec![0, 1, 2];

//     let mut nodo = Nodo::new(&id, ip, puerto, puerto + 10000, true);
//     nodo.slots = slots.clone();

//     assert_eq!(nodo.info.id, id);
//     assert_eq!(nodo.slots, slots);
// }
