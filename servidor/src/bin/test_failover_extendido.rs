use servidor::cluster::bus::Mensaje;
use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo::Nodo;
use servidor::cluster::nodo_info::{Estado, NodoInfo};
use servidor::cluster::nodo_runner::{procesar_mensajes, registrar_voto};
use servidor::server_logger::ServerLogger;

use std::net::IpAddr;
use std::str::FromStr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    // --- Logger ---
    let mut logger = ServerLogger::new("nodo_test_output.log".to_string(), true);
    let logger_sender = logger.get_sender();
    thread::spawn(move || logger.listen());

    // --- Nodo y ClusterBus ---
    let ip = IpAddr::from_str("127.0.0.1").unwrap();
    let nodo = Arc::new(Mutex::new(Nodo::new(
        "nodo_test",
        ip,
        7000,
        8000,
        false,
        logger_sender.clone(),
    )));
    let bus = Arc::new(ClusterBus::nuevo(
        "nodo_test".to_string(),
        8000,
        logger_sender.clone(),
    ));

    // --- Conectar el bus al propio nodo para que enviar_a funcione ---
    let mi_addr = format!("{}:{}", ip, 8000);
    bus.conectar_a("nodo_test", &mi_addr)
        .expect("debería poder conectar al propio nodo_test");

    // --- Cola de mensajes y flag de ACK recibido ---
    let mensajes: Arc<Mutex<Vec<Mensaje>>> = Arc::new(Mutex::new(Vec::new()));
    let auth_request_enviado = Arc::new(AtomicBool::new(false));

    // Hilo que procesa mensajes y pone la flag cuando inicia elección
    {
        let nodo_clone = Arc::clone(&nodo);
        let bus_clone = Arc::clone(&bus);
        let mensajes_clone = Arc::clone(&mensajes);
        let flag = Arc::clone(&auth_request_enviado);

        thread::spawn(move || {
            loop {
                procesar_mensajes(&nodo_clone, &mensajes_clone, &bus_clone);
                let n = nodo_clone.lock().unwrap();
                if n.election_in_progress.is_some() {
                    flag.store(true, Ordering::SeqCst);
                }
                drop(n);
                thread::sleep(Duration::from_millis(20));
            }
        });
    }

    // Hilo del listener real del bus (simula producción)
    {
        let mensajes_clone = Arc::clone(&mensajes);
        bus.iniciar_escucha(Arc::new(move |msg| {
            if let Ok(mut cola) = mensajes_clone.lock() {
                cola.push(msg);
            }
        }));
    }

    // --- Configuración inicial del estado del cluster ---
    {
        let mut n = nodo.lock().unwrap();
        n.info.repl_offset = 1200;

        // Réplicas del nodo fallido
        for i in 1..=2 {
            let id = format!("nodo_replica_{}", i);
            let mut replica = NodoInfo::new(&id, ip, 7000 + i, 8000 + i, false);
            replica.repl_offset = 800;
            replica.master_id = Some("nodo_fallido".to_string());
            n.tabla_nodos.insert(id.clone(), replica);
        }

        // Dos maestros activos
        for i in 1..=2 {
            let id = format!("nodo_master_{}", i);
            let mut master = NodoInfo::new(&id, ip, 7010 + i, 8010 + i, true);
            master.estado = Estado::Active;
            n.tabla_nodos.insert(id.clone(), master);
        }

        // Nodo originalmente fallido
        let mut fail = NodoInfo::new("nodo_fallido", ip, 7020, 8020, true);
        fail.estado = Estado::Fail;
        fail.config_epoch = 10;
        n.tabla_nodos.insert("nodo_fallido".to_string(), fail);

        n.info.master_id = Some("nodo_fallido".to_string());
    }

    // Registrar el voto inicial
    registrar_voto(&nodo, "nodo_master_1", "nodo_fallido", &bus);

    // Esperar a que el proceso de promoción arranque
    let timeout = Duration::from_secs(5);
    let start = Instant::now();
    while !auth_request_enviado.load(Ordering::SeqCst) {
        if start.elapsed() > timeout {
            println!("Timeout esperando FailoverAuthRequest");
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }

    // Simular ACKs de los maestros
    for master_id in &["nodo_master_1", "nodo_master_2"] {
        let bus_clone = Arc::clone(&bus);
        let id = master_id.to_string();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(300)); // simula latencia
            let _ = bus_clone.enviar_a(
                "nodo_test",
                &Mensaje::FailoverAuthAck {
                    from_id: id.clone(),
                    epoch: 1,
                },
            );
        });
    }

    // Dar tiempo a procesar los ACKs y verificar el resultado
    thread::sleep(Duration::from_secs(5));

    let n = nodo.lock().unwrap();
    println!(
        "[RESULTADO TEST] ¿{} es master?: {}, election_in_progress: {:?}",
        n.info.id, n.info.es_master, n.election_in_progress
    );
}
