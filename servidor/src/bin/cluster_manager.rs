use servidor::cluster::bus::Mensaje;
use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo_info::NodoInfo;
use servidor::config::NodoConfig;
use servidor::server_logger::{Event, ServerLogger};

use std::fs;
use std::sync::mpsc;
use std::thread;
use std::thread::sleep;
use std::time::Duration;
use std::net::IpAddr;


const RETRIES: usize = 5;
const RETRY_INTERVAL_MS: u64 = 1000;

fn main() {
    println!("Iniciando Cluster Manager");

    let mut logger = ServerLogger::new("/tmp/cluster_manager.log".into(), true);
    let sender = logger.get_sender();
    thread::spawn(move || logger.listen());

    let ruta_config = if corriendo_en_docker() {
        "/app/nodos"
    } else {
        "./nodos"
    };
    let nodos = cargar_nodos_desde_configs(ruta_config, &sender);

    // let nodos = cargar_nodos_desde_configs("./nodos/", &sender);

    let masters: Vec<_> = nodos
        .iter()
        .filter(|(_, cfg)| cfg.es_master)
        .map(|(id, cfg)| (id, cfg))
        .collect();

    let replicas: Vec<_> = nodos
        .iter()
        .filter(|(_, cfg)| !cfg.es_master)
        .map(|(id, cfg)| (id, cfg))
        .collect();

    let _ = sender.send(Event::Information(format!("Masters: {}", masters.len())));
    let _ = sender.send(Event::Information(format!("Replicas: {}", replicas.len())));

    ejecutar_meet(&nodos, &sender);
    sleep(Duration::from_secs(2));

    esperar_que_todos_esten_online(&nodos, &sender);
    asignar_slots(&masters, &sender);
    asignar_replicas_round_robin(&masters, &replicas, &sender);
}

fn corriendo_en_docker() -> bool {
    std::env::var("EN_DOCKER").unwrap_or_default() == "1"
}
fn direccion_para_conexion(node_id: &str, ip: IpAddr, puerto: u16) -> String {
    if corriendo_en_docker() && ip == IpAddr::from([127, 0, 0, 1]) {
        format!("{}:{}", node_id, puerto) // usar nombre del contenedor
    } else {
        format!("{}:{}", ip, puerto)
    }
}

fn cargar_nodos_desde_configs(
    path: &str,
    logger: &mpsc::Sender<Event>,
) -> Vec<(String, NodoConfig)> {
    let mut nodos = Vec::new();
    let en_docker = corriendo_en_docker();

    let entries = match fs::read_dir(path) {
        Ok(e) => e,
        Err(err) => {
            let _ = logger.send(Event::ErrorEvent(format!(
                "Error leyendo directorio de configs: {}",
                err
            )));
            return nodos;
        }
    };

    for entry_result in entries {
        let entry = match entry_result {
            Ok(e) => e,
            Err(err) => {
                let _ = logger.send(Event::ErrorEvent(format!(
                    "Error accediendo a una entrada: {}",
                    err
                )));
                continue;
            }
        };

        let path = entry.path();
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("conf") {
            let path_str = match path.to_str() {
                Some(s) => s,
                None => {
                    let _ = logger.send(Event::ErrorEvent(
                        "No se pudo convertir path a string".into(),
                    ));
                    continue;
                }
            };

            match NodoConfig::load(path_str) {
                Ok(config) => {
                    let direccion = direccion_para_conexion(
                        &config.node_id,
                        config.ip,
                        config.puerto_clientes,
                    );

                    let _ = logger.send(Event::Information(format!(
                        "Cargado nodo: {} -> {}",
                        config.node_id, direccion
                    )));
                    nodos.push((config.node_id.clone(), config));
                }
                Err(err) => {
                    let _ = logger.send(Event::ErrorEvent(format!(
                        "Error parseando config '{}': {}",
                        path_str, err
                    )));
                }
            }
        }
    }

    nodos
}



fn ejecutar_meet(nodos: &Vec<(String, NodoConfig)>, logger: &mpsc::Sender<Event>) {
    for (id_a, nodo_a) in nodos {
        let direccion_a = direccion_para_conexion(id_a, nodo_a.ip, nodo_a.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0, logger.clone());

        let _ = bus.conectar_a(id_a, &direccion_a);

        for (id_b, nodo_b) in nodos {
            if id_a != id_b {
                let info_b = NodoInfo::new(
                    &nodo_b.node_id,
                    nodo_b.ip,
                    nodo_b.puerto_clientes,
                    nodo_b.puerto_cluster,
                    nodo_b.es_master,
                );
                if let Err(error) = bus.enviar_a(id_a, &Mensaje::Meet(info_b.clone())) {
                    let _ = logger.send(Event::ErrorEvent(format!(
                        "error: {} enviando mensaje a: {}",
                        error, info_b.id
                    )));
                }
            }
        }
    }

    let _ = logger.send(Event::Important("MEET completo.".into()));
}

fn esperar_que_todos_esten_online(nodos: &Vec<(String, NodoConfig)>, logger: &mpsc::Sender<Event>) {
    let _ = logger.send(Event::Important(
        "Esperando que todos los nodos estén online...".into(),
    ));

    for (id, nodo) in nodos {
        let direccion = direccion_para_conexion(id, nodo.ip, nodo.puerto_cluster);
        let mut conectado = false;

        for intento in 1..=RETRIES {
            let bus = ClusterBus::nuevo("manager".to_string(), 0, logger.clone());
            if bus.conectar_a(id, &direccion).is_ok() {
                conectado = true;
                let _ = logger.send(Event::Information(format!("[manager] Nodo {} online.", id)));
                break;
            } else {
                let _ = logger.send(Event::Information(format!(
                    "[manager] Intento {}/{} fallido para nodo {}. Reintentando...",
                    intento, RETRIES, id
                )));
                sleep(Duration::from_millis(RETRY_INTERVAL_MS));
            }
        }

        if !conectado {
            let _ = logger.send(Event::ErrorEvent(format!(
                "[manager] ERROR: Nodo {} no responde.",
                id
            )));
        }
    }

    let _ = logger.send(Event::Important("Todos los nodos disponibles.".into()));
}

fn asignar_slots(masters: &Vec<(&String, &NodoConfig)>, logger: &mpsc::Sender<Event>) {
    if masters.is_empty() {
        let _ = logger.send(Event::ErrorEvent("No se detectaron nodos master. Abortando.".into()));
        return;
    }
    let total_slots = 16384;
    let slots_por_nodo = total_slots / masters.len();

    for (i, (id, cfg)) in masters.iter().enumerate() {
        let start = i * slots_por_nodo;
        let end = if i == masters.len() - 1 {
            total_slots
        } else {
            (i + 1) * slots_por_nodo
        };

        let slots: Vec<u16> = (start as u16..end as u16).collect();

        let direccion = direccion_para_conexion(id, cfg.ip, cfg.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0, logger.clone());
        let _ = bus.conectar_a(id, &direccion);
        if let Err(error) = bus.enviar_a(id, &Mensaje::AssignSlots(slots)) {
            let _ = logger.send(Event::ErrorEvent(format!(
                "error: {} al enviar a: {}",
                error, id
            )));
        }

        let _ = logger.send(Event::Information(format!(
            "Slots {}..{} asignados a master {}",
            start,
            end - 1,
            id
        )));
    }
}

fn asignar_replicas_round_robin(
    masters: &[(&String, &NodoConfig)],
    replicas: &Vec<(&String, &NodoConfig)>,
    logger: &mpsc::Sender<Event>,
) {
    let total_masters = masters.len();
    let total_slots = 16384;
    let slots_por_nodo = total_slots / total_masters;

    for (index, (replica_id, replica_cfg)) in replicas.iter().enumerate() {
        let master_idx = index % total_masters;
        let (master_id, master_cfg) = masters[master_idx];

        let start = master_idx * slots_por_nodo;
        let end = if master_idx == total_masters - 1 {
            total_slots
        } else {
            (master_idx + 1) * slots_por_nodo
        };
        let slots: Vec<u16> = (start as u16..end as u16).collect();

        let direccion_replica = direccion_para_conexion(replica_id, replica_cfg.ip, replica_cfg.puerto_cluster);
        let bus_r = ClusterBus::nuevo("manager".to_string(), 0, logger.clone());
        let _ = bus_r.conectar_a(replica_id, &direccion_replica);
        let _ = bus_r.enviar_a(
            replica_id,
            &Mensaje::AssignReplica {
                replica_id: (*replica_id).clone(),
                master_id: (*master_id).clone(),
            },
        );
        let _ = bus_r.enviar_a(replica_id, &Mensaje::AssignSlots(slots.clone()));

        let direccion_master = direccion_para_conexion(master_id, master_cfg.ip, master_cfg.puerto_cluster);
        let bus_m = ClusterBus::nuevo("manager".to_string(), 0, logger.clone());
        let _ = bus_m.conectar_a(master_id, &direccion_master);
        let _ = bus_m.enviar_a(
            master_id,
            &Mensaje::AssignReplica {
                replica_id: (*replica_id).clone(),
                master_id: (*master_id).clone(),
            },
        );

        let _ = logger.send(Event::Information(format!(
            "Replica {} asignada a master {} con slots {}..{}",
            replica_id,
            master_id,
            start,
            end - 1
        )));
    }

    let _ = logger.send(Event::Important(
        "Asignación de réplicas (round-robin) finalizada.".into(),
    ));
}
