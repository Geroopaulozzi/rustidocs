use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_runner::run_nodo;
use servidor::config::NodoConfig;
use servidor::server_logger::{ServerLogger};
use std::env;
use std::sync::{Arc, Mutex};
use std::thread;

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Uso: {} <path/to/redis.conf>", args[0]);
        return;
    }

    // Intentar cargar configuración
    if let Ok(config) = NodoConfig::load(&args[1]) {
        // Crear el logger compartido
        let mut logger = ServerLogger::new(config.log_path.clone(), config.log_info_mode);
        let logger_sender = logger.get_sender();
        thread::spawn(move || logger.listen());

        // Crear ClusterBus con logger
        let bus = Arc::new(ClusterBus::nuevo(
            config.node_id.clone(),
            config.puerto_cluster,
            logger_sender.clone(),
        ));

        // Crear Nodo con el mismo logger
        let nodo = Arc::new(Mutex::new(Nodo::new(
            &config.node_id,
            config.ip,
            config.puerto_clientes,
            config.puerto_cluster,
            config.es_master,
            logger_sender.clone(),
        )));

        run_nodo(nodo, bus);
    }
}
