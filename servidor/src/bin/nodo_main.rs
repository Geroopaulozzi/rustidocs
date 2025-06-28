use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_runner::run_nodo;
use servidor::config::NodoConfig;
use std::env;
use std::sync::{Arc, Mutex};

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Uso: {} <path/to/redis.conf>", args[0]);
        return;
    }

    // Intentar cargar configuración
    if let Ok(config) = NodoConfig::load(&args[1]) {
        let bus = Arc::new(ClusterBus::nuevo(
            config.node_id.clone(),
            config.puerto_cluster,
        ));

        let nodo = Arc::new(Mutex::new(Nodo::new(
            &config.node_id,
            config.ip,
            config.puerto_clientes,
            config.puerto_cluster,
            config.es_master,
            config.log_path,
            config.log_info_mode,
        )));

        run_nodo(nodo, bus);
    }
}
