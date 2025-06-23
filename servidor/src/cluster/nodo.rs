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

/// Representa un nodo del cluster Redis. Puede actuar como master o réplica.
/// Almacena información de estado, réplicas, base de datos, nodos conocidos,
/// votos recibidos para detección de fallos, y registros de Pub/Sub.
#[derive(Clone)]
pub struct Nodo {
    /// Información de identificación y estado del nodo.
    pub info: NodoInfo,

    /// Réplicas asignadas a este nodo (si es master).
    pub replicas: Vec<NodoInfo>,

    /// Base de datos interna (concurrente) del nodo.
    pub db: Arc<RwLock<Infrastructure>>,

    /// Tabla con información de los nodos conocidos en el cluster.
    pub tabla_nodos: HashMap<String, NodoInfo>,

    /// Mapa de votos recibidos de otros nodos para declarar FAIL a un nodo.
    pub votos_recibidos: HashMap<String, HashSet<String>>,

    /// Registro de suscripciones Pub/Sub activas en este nodo.
    pub pubsub_registry: Arc<PubSubRegistry>,

    /// Canal para enviar eventos de log al `ServerLogger`.
    logger_sender: Sender<Event>,
    pub user_db: UserDatabase,
}

impl Nodo {
    /// Crea un nuevo nodo Redis con configuración inicial.
    ///
    /// # Parámetros
    /// * `id` - Identificador único del nodo.
    /// * `ip` - Dirección IP del nodo.
    /// * `puerto_clientes` - Puerto TCP para clientes.
    /// * `puerto_cluster` - Puerto de comunicación con otros nodos del cluster.
    /// * `es_master` - Indica si el nodo arranca como master.
    /// * `log_path` - Ruta del archivo de log del nodo.
    ///
    /// # Retorna
    /// Un nodo inicializado con una base de datos vacía y logger activado.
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
            logger_sender,
            user_db,
        }
    }

    /// Agrega una réplica a este nodo (válido si es master).
    ///
    /// # Parámetros
    /// * `replica` - Información del nodo réplica a registrar.
    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    /// Asigna el conjunto de slots de hash que debe manejar este nodo.
    ///
    /// # Parámetros
    /// * `slots` - Vector con los números de slot asignados.
    pub fn set_slots(&mut self, slots: Vec<u16>) {
        self.info.slots = slots;
    }

    /// Devuelve un clon del canal de logger asociado al nodo.
    ///
    /// Este canal se puede usar para registrar eventos desde otros contextos.
    pub fn get_logger_sender(&self) -> Sender<Event> {
        self.logger_sender.clone()
    }
}
