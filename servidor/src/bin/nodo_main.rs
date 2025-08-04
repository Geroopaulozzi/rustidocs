use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_runner::run_nodo;
use servidor::config::NodoConfig;
use servidor::server_logger::ServerLogger;

use std::env;
use std::io::{self, Read};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::Duration;

static SHUTDOWN: AtomicBool = AtomicBool::new(false);

fn main() {
    // Hilo que detecta el cierre de stdin
    thread::spawn(|| {
        let mut buf = [0u8; 1];
        let stdin = io::stdin();
        if stdin.lock().read(&mut buf).unwrap_or(0) == 0 {
            println!("[🔻] STDIN cerrado. Señal de apagado recibida.");
            SHUTDOWN.store(true, Ordering::SeqCst);
        }
    });

    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Uso: {} <path/to/redis.conf>", args[0]);
        return;
    }

    if let Ok(config) = NodoConfig::load(&args[1]) {
        let mut logger = ServerLogger::new(config.log_path.clone(), config.log_info_mode);
        let logger_sender = logger.get_sender();
        thread::spawn(move || logger.listen());

        let bus = Arc::new(ClusterBus::nuevo(
            config.node_id.clone(),
            config.puerto_cluster,
            logger_sender.clone(),
        ));

        let nodo = Arc::new(Mutex::new(Nodo::new(
            &config.node_id,
            config.ip,
            config.puerto_clientes,
            config.puerto_cluster,
            config.es_master,
            logger_sender.clone(),
        )));

        let nodo_clon = nodo.clone();
        let bus_clon = bus.clone();

        let handle = thread::spawn(move || {
            run_nodo(nodo_clon, bus_clon);
        });

        while !SHUTDOWN.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(250));
        }

        println!("[🧹] Esperando que el nodo termine...");
        handle.join().ok();
        println!("[✅] Nodo cerrado correctamente.");
    }
}
