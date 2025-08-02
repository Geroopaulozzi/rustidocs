use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_runner::run_nodo;
use servidor::config::NodoConfig;
use servidor::server_logger::ServerLogger;
use std::env;
use std::sync::{Arc, Mutex};
use std::thread;
use std::sync::atomic::{AtomicBool, Ordering};

static SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_sigterm(_signal: i32) {
    println!("[🔻 SEÑAL] Recibida señal de cierre (SIGTERM/SIGINT), iniciando shutdown...");
    SHUTDOWN.store(true, Ordering::SeqCst);
}

fn instalar_manejadores_de_seniales() {
    unsafe {
        libc::signal(libc::SIGTERM, handle_sigterm as usize);
        libc::signal(libc::SIGINT, handle_sigterm as usize);
    }
}

fn main() {
    instalar_manejadores_de_seniales(); // 👈 Instalamos al inicio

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

        // 🧠 Ciclo de vida del nodo con chequeo periódico del flag de cierre
        let nodo_clon = nodo.clone();
        let bus_clon = bus.clone();

        let handle = thread::spawn(move || {
            run_nodo(nodo_clon, bus_clon);
        });

        // Esperamos a que se dispare la señal
        while !SHUTDOWN.load(Ordering::SeqCst) {
            thread::sleep(std::time::Duration::from_millis(250));
        }

        println!("[🧹] Señal de apagado recibida. Esperando finalización del nodo...");
        handle.join().ok();
        println!("[✅] Nodo cerrado correctamente.");
    }
}
