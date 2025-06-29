use crate::cluster::nodo_info::NodoInfo;
use crate::infrastructure::Infrastructure;
use crate::redis_commands::pubsub::PubSubRegistry;
use crate::server_logger::Event;
use crate::user_db::UserDatabase;
use common::errors::Error::CouldntReadFile;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::net::IpAddr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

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
        logger_sender: Sender<Event>,
    ) -> Self {
        let mut user_db = if let Ok(mut readable_file) = File::open("/tmp/dump_load_user_db") {
            match UserDatabase::load(&mut readable_file) {
                Ok(db) => db,
                Err(e) => {
                    let _ = logger_sender.send(Event::ErrorEvent(format!(
                        "user_db could not be loaded due to: {}",
                        e
                    )));
                    UserDatabase::new()
                }
            }
        } else {
            let _ = logger_sender.send(Event::ErrorEvent(format!(
                "user_db could not be loaded due to: {}",
                CouldntReadFile
            )));
            UserDatabase::new()
        };

        let _ = user_db.register_user("camel_case", "camel_case");

        Nodo {
            info: NodoInfo::new(id, ip, puerto_clientes, puerto_cluster, es_master),
            replicas: Vec::new(),
            db: Arc::new(RwLock::new(Infrastructure::new())),
            tabla_nodos: HashMap::new(),
            votos_recibidos: HashMap::new(),
            pfail_reportados: HashSet::new(),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
            logger_sender,
            user_db,
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    pub fn set_slots(&mut self, slots: Vec<u16>) {
        self.info.slots = slots.clone();

        if let Some(info) = self.tabla_nodos.get_mut(&self.info.id) {
            info.slots = slots;
        } else {
            self.tabla_nodos
                .insert(self.info.id.clone(), self.info.clone());
        }
    }

    pub fn log_info(&self, msg: &str) {
        let _ = self.logger_sender.send(Event::Information(msg.to_string()));
    }

    pub fn log_error(&self, msg: &str) {
        let _ = self.logger_sender.send(Event::ErrorEvent(msg.to_string()));
    }

    pub fn log_important(&self, msg: &str) {
        let _ = self.logger_sender.send(Event::Important(msg.to_string()));
    }

    pub fn get_logger(&self) -> Sender<Event> {
        self.logger_sender.clone()
    }
}
