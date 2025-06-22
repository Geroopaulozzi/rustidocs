use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_runner::run_nodo;
use servidor::config::NodoConfig;
use std::env;
use std::sync::{Arc, Mutex};

/// Punto de entrada principal para el binario del nodo Redis Cluster.
///
/// Este ejecutable espera recibir por argumento la ruta a un archivo de configuración
/// `.conf` que defina los parámetros del nodo (IP, puertos, ID, etc.).
///
/// Carga la configuración, inicializa la estructura del nodo y su bus de comunicación,
/// y finalmente lanza el ciclo de vida del nodo (`run_nodo`).
///
/// # Uso
/// ```bash
/// cargo run --bin nodo_main -- ./nodos/nodo_0.conf
/// ```
///
/// # Formato del archivo de configuración
/// El archivo debe contener líneas del estilo:
/// ```txt
/// node_id nodo_0
/// ip 127.0.0.1
/// puerto_clientes 7000
/// puerto_cluster 17000
/// es_master true
/// log_path nodo_0.log
/// ```
fn main() {
    let args: Vec<String> = env::args().collect();

    // Validar cantidad de argumentos
    if args.len() != 2 {
        eprintln!("Uso: {} <path/to/redis.conf>", args[0]);
        return;
    }

    // Intentar cargar configuración
    if let Ok(config) = NodoConfig::load(&args[1]) {
        // Crear bus de comunicación de cluster
        let bus = Arc::new(ClusterBus::nuevo(
            config.node_id.clone(),
            config.puerto_cluster,
        ));

        // Inicializar el nodo con sus datos de configuración
        let nodo = Arc::new(Mutex::new(Nodo::new(
            &config.node_id,
            config.ip,
            config.puerto_clientes,
            config.puerto_cluster,
            config.es_master,
            config.log_path.clone(),
            config.log_info_mode,
        )));

        // Ejecutar ciclo de vida del nodo
        run_nodo(nodo, bus);
    } else {
        eprint!("Error cargando configuración");
    }
}
