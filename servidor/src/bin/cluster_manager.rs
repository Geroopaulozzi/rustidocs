use servidor::cluster::bus::Mensaje;
use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo_info::NodoInfo;
use servidor::config::NodoConfig;

use std::fs;
use std::thread::sleep;
use std::time::Duration;

const RETRIES: usize = 5;
const RETRY_INTERVAL_MS: u64 = 1000;

fn main() {
    println!("Iniciando Cluster Manager");

    let nodos = cargar_nodos_desde_configs("./nodos/");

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

    println!("Masters: {}", masters.len());
    println!("Replicas: {}", replicas.len());

    ejecutar_meet(&nodos);
    sleep(Duration::from_secs(2));

    esperar_que_todos_esten_online(&nodos);
    asignar_slots(&masters);
    asignar_replicas_round_robin(&masters, &replicas);
}

fn cargar_nodos_desde_configs(path: &str) -> Vec<(String, NodoConfig)> {
    let mut nodos = Vec::new();

    for entry in fs::read_dir(path).expect("Error leyendo directorio de configs") {
        let entry = entry.expect("Error en entry");
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("conf") {
            let config = NodoConfig::load(path.to_str().unwrap()).expect("Error parseando config");
            nodos.push((config.node_id.clone(), config));
        }
    }

    nodos
}

fn ejecutar_meet(nodos: &Vec<(String, NodoConfig)>) {
    for (id_a, nodo_a) in nodos {
        let direccion_a = format!("{}:{}", nodo_a.ip, nodo_a.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0);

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
                    eprintln!("error: {} enviando mensaje a: {}", error, info_b.id)
                }
            }
        }
    }

    println!("MEET completo.");
}

fn esperar_que_todos_esten_online(nodos: &Vec<(String, NodoConfig)>) {
    println!("Esperando que todos los nodos estén online...");

    for (id, nodo) in nodos {
        let direccion = format!("{}:{}", nodo.ip, nodo.puerto_cluster);
        let mut conectado = false;

        for intento in 1..=RETRIES {
            let bus = ClusterBus::nuevo("manager".to_string(), 0);
            if bus.conectar_a(id, &direccion).is_ok() {
                conectado = true;
                println!("[manager] Nodo {} online.", id);
                break;
            } else {
                println!(
                    "[manager] Intento {}/{} fallido para nodo {}. Reintentando...",
                    intento, RETRIES, id
                );
                sleep(Duration::from_millis(RETRY_INTERVAL_MS));
            }
        }

        if !conectado {
            println!("[manager] ERROR: Nodo {} no responde.", id);
        }
    }

    println!("Todos los nodos disponibles.");
}

fn asignar_slots(masters: &Vec<(&String, &NodoConfig)>) {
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

        let direccion = format!("{}:{}", cfg.ip, cfg.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0);
        let _ = bus.conectar_a(id, &direccion);
        if let Err(error) = bus.enviar_a(id, &Mensaje::AssignSlots(slots)) {
            eprintln!("error: {} al enviar a: {}", error, id);
        }

        println!("Slots {}..{} asignados a master {}", start, end - 1, id);
    }
}

fn asignar_replicas_round_robin(
    masters: &[(&String, &NodoConfig)],
    replicas: &Vec<(&String, &NodoConfig)>,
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

        // Enviar a la réplica
        let direccion_replica = format!("{}:{}", replica_cfg.ip, replica_cfg.puerto_cluster);
        let bus_r = ClusterBus::nuevo("manager".to_string(), 0);
        let _ = bus_r.conectar_a(replica_id, &direccion_replica);
        if let Err(error) = bus_r.enviar_a(
            replica_id,
            &Mensaje::AssignReplica {
                replica_id: (*replica_id).clone(),
                master_id: (*master_id).clone(),
            },
        ) {
            eprintln!("error: {} al enviar a: {}", error, replica_id);
        }
        if let Err(error) = bus_r.enviar_a(replica_id, &Mensaje::AssignSlots(slots.clone())) {
            eprintln!("error: {} al enviar a: {}", error, replica_id);
        }

        // Enviar al master también
        let direccion_master = format!("{}:{}", master_cfg.ip, master_cfg.puerto_cluster);
        let bus_m = ClusterBus::nuevo("manager".to_string(), 0);
        let _ = bus_m.conectar_a(master_id, &direccion_master);
        if let Err(error) = bus_m.enviar_a(
            master_id,
            &Mensaje::AssignReplica {
                replica_id: (*replica_id).clone(),
                master_id: (*master_id).clone(),
            },
        ) {
            eprintln!("error: {} al enviar a: {}", error, master_id);
        }

        println!(
            "Replica {} asignada a master {} con slots {}..{}",
            replica_id,
            master_id,
            start,
            end - 1
        );
    }

    println!("Asignación de réplicas (round-robin) finalizada.");
}
