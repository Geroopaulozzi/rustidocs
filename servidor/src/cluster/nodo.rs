use crate::cluster::nodo_info::NodoInfo;
use crate::infrastructure::Infrastructure;
use crate::redis_commands::pubsub::PubSubRegistry;
use crate::server_logger::{Event, ServerLogger};
use crate::user_db::UserDatabase;
use common::errors::Error::CouldntReadFile;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::net::IpAddr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};
use std::thread;

#[derive(Clone)]
pub struct Nodo {
    pub info: NodoInfo,
    pub replicas: Vec<NodoInfo>,
    pub db: Arc<RwLock<Infrastructure>>,
    pub tabla_nodos: HashMap<String, NodoInfo>,
    pub votos_recibidos: HashMap<String, HashSet<String>>,
    pub pfail_reportados: HashSet<String>,
    pub pubsub_registry: Arc<PubSubRegistry>,
    logger_sender: Sender<Event>,
    pub user_db: UserDatabase,
}

impl Nodo {
    pub fn new(
        id: &str,
        ip: IpAddr,
        puerto_clientes: u16,
        puerto_cluster: u16,
        es_master: bool,
        log_path: String,
        info_mode: bool,
    ) -> Self {
        let mut logger = ServerLogger::new(log_path.clone(), info_mode);
        let logger_sender = logger.get_sender();
        thread::spawn(move || logger.listen());
        let mut user_db = match log_path.as_str() {
            "None" => UserDatabase::new(),
            _ => {
                if let Ok(mut readable_file) = File::open("/tmp/dump_load_user_db") {
                    match UserDatabase::load(&mut readable_file) {
                        Ok(db) => db,
                        Err(e) => {
                            _ = logger_sender.send(Event::ErrorEvent(format!(
                                "user_db could not be loaded due to: {}",
                                e
                            )));
                            UserDatabase::new()
                        }
                    }
                } else {
                    _ = logger_sender.send(Event::ErrorEvent(format!(
                        "user_db could not be loaded due to: {}",
                        CouldntReadFile
                    )));
                    UserDatabase::new()
                }
            }
        };
        _ = user_db.register_user("camel_case", "camel_case");
        Nodo {
            info: NodoInfo::new(id, ip, puerto_clientes, puerto_cluster, es_master),
            replicas: Vec::new(),
            db: Arc::new(RwLock::new(Infrastructure::new())),
            tabla_nodos: HashMap::new(),
            votos_recibidos: HashMap::new(),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
            pfail_reportados: HashSet::new(),
            logger_sender,
            user_db,
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    pub fn set_slots(&mut self, slots: Vec<u16>) {
        // Actualiza los slots en info del propio nodo
        self.info.slots = slots.clone();

        // ️ Muy importante: también actualizar slots en tabla_nodos[id]
        if let Some(info) = self.tabla_nodos.get_mut(&self.info.id) {
            info.slots = slots;
        } else {
            self.tabla_nodos
                .insert(self.info.id.clone(), self.info.clone());
        }
    }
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
