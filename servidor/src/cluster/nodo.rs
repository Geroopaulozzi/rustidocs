use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::nodo_metadata::NodoMetadata;
use crate::infrastructure::Infrastructure;
use crate::redis_commands::pubsub::PubSubRegistry;
use crate::server_logger::Event;
use crate::user_db::UserDatabase;
use common::errors::Error::CouldntReadFile;
use std::collections::{HashMap, HashSet};
use std::fs::{File, create_dir_all};
use std::net::IpAddr;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};
use std::time::Instant;

#[derive(Clone)]
pub struct Nodo {
    pub tiempo_inicio: Instant,
    pub info: NodoInfo,
    pub replicas: Vec<NodoInfo>,
    pub db: Arc<RwLock<Infrastructure>>,
    pub tabla_nodos: HashMap<String, NodoInfo>,
    pub votos_recibidos: HashMap<String, HashSet<String>>,
    pub pfail_reportados: HashSet<String>,
    pub pubsub_registry: Arc<PubSubRegistry>,
    pub user_db: UserDatabase,
    logger_sender: Sender<Event>,

    // Nuevos campos para failover y epoch
    pub current_epoch: u64,
    pub last_vote_epoch: u64,
    pub election_in_progress: Option<u64>,
    pub received_auth_acks: HashSet<String>,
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
        let data_path = format!("./data/{}", id);
        let _ = create_dir_all(&data_path);

        let mut user_db =
            if let Ok(mut readable_file) = File::open(format!("{}/dump_load_user_db", data_path)) {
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

        let db = match File::open(format!("{}/{}_ultimo.bkp", data_path, id)) {
            Ok(mut f) => match Infrastructure::load(&mut f) {
                Ok(db) => {
                    let _ = logger_sender.send(Event::Important(format!(
                        "[{}] Backup de DB restaurado correctamente",
                        id
                    )));
                    db
                }
                Err(e) => {
                    let _ = logger_sender.send(Event::ErrorEvent(format!(
                        "[{}] Error cargando Infrastructure desde backup: {}",
                        id, e
                    )));
                    Infrastructure::new()
                }
            },
            Err(_) => Infrastructure::new(),
        };

        let (info, tabla_nodos, current_epoch, last_vote_epoch) =
            match File::open(format!("{}/{}.metadata", data_path, id)) {
                Ok(mut f) => match NodoMetadata::load(&mut f) {
                    Ok(meta) => {
                        let _ = logger_sender.send(Event::Information(format!(
                            "[{}] Metadata restaurada desde backup",
                            id
                        )));
                        (
                            meta.self_info,
                            meta.tabla_nodos,
                            meta.current_epoch,
                            meta.last_vote_epoch,
                        )
                    }
                    Err(e) => {
                        let _ = logger_sender.send(Event::ErrorEvent(format!(
                            "[{}] Error cargando metadata: {}",
                            id, e
                        )));
                        (
                            NodoInfo::new(id, ip, puerto_clientes, puerto_cluster, es_master),
                            HashMap::new(),
                            0,
                            0,
                        )
                    }
                },
                Err(_) => {
                    let _ = logger_sender.send(Event::Information(format!(
                        "[{}] No se encontró metadata, usando configuración nueva",
                        id
                    )));
                    (
                        NodoInfo::new(id, ip, puerto_clientes, puerto_cluster, es_master),
                        HashMap::new(),
                        0,
                        0,
                    )
                }
            };

        Nodo {
            info,
            replicas: Vec::new(),
            db: Arc::new(RwLock::new(db)),
            tabla_nodos,
            votos_recibidos: HashMap::new(),
            pfail_reportados: HashSet::new(),
            pubsub_registry: Arc::new(PubSubRegistry::new()),
            user_db,
            logger_sender,
            tiempo_inicio: Instant::now(),

            current_epoch,
            last_vote_epoch,
            election_in_progress: None,
            received_auth_acks: HashSet::new(),
        }
    }

    pub fn guardar_metadata(&self) {
        let path = format!("./data/{}/{}.metadata", self.info.id, self.info.id);
        let metadata = NodoMetadata {
            self_info: self.info.clone(),
            tabla_nodos: self.tabla_nodos.clone(),
            current_epoch: self.current_epoch,
            last_vote_epoch: self.last_vote_epoch,
        };
        if let Ok(mut f) = File::create(&path) {
            if let Err(e) = metadata.dump(&mut f) {
                self.log_error(&format!(
                    "[{}] Error guardando metadata: {}",
                    self.info.id, e
                ));
            } else {
                self.log_info(&format!("[{}] Metadata guardada en {}", self.info.id, path));
            }
        } else {
            self.log_error(&format!(
                "[{}] No se pudo crear archivo de metadata en {}",
                self.info.id, path
            ));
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
