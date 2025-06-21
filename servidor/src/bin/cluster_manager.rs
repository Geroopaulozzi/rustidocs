//! # Cluster Manager
//!
//! Este módulo ejecuta el rol de administrador del Redis Cluster. Su objetivo es:
//!
//! 1. Cargar las configuraciones de los nodos desde archivos `.conf`.
//! 2. Enviar mensajes `MEET` a todos los nodos para que se conozcan entre sí.
//! 3. Esperar a que todos los nodos estén online y conectados.
//! 4. Asignar slots de manera equitativa entre los nodos master.
//! 5. Asignar réplicas en round-robin a cada master.
//!
//! Este programa debe ejecutarse una vez que todos los nodos están activos.

use servidor::cluster::bus::Mensaje;
use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo_info::NodoInfo;
use servidor::config::NodoConfig;

use std::fs;
use std::thread::sleep;
use std::time::Duration;

const RETRIES: usize = 5;
const RETRY_INTERVAL_MS: u64 = 1000;

/// Punto de entrada principal del `cluster_manager`.
///
/// Ejecuta todas las etapas de coordinación del cluster.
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

/// Carga todos los archivos `.conf` del directorio indicado y los convierte en `NodoConfig`.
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

/// Envia mensajes `MEET` entre todos los nodos del cluster para que se conozcan entre sí.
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
                bus.enviar_a(id_a, &Mensaje::Meet(info_b), None);
            }
        }
    }

    println!("MEET completo.");
}

/// Espera a que todos los nodos respondan una conexión TCP en su puerto de cluster.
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

/// Asigna los 16384 slots de Redis de forma uniforme entre los nodos master.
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
        bus.enviar_a(id, &Mensaje::AssignSlots(slots), None);

        println!("Slots {}..{} asignados a master {}", start, end - 1, id);
    }
}

/// Asigna réplicas a los masters utilizando round-robin y les asigna los mismos slots.
fn asignar_replicas_round_robin(
    masters: &[(&String, &NodoConfig)],
    replicas: &Vec<(&String, &NodoConfig)>,
) {
    let total_masters = masters.len();
    let total_slots = 16384;
    let slots_por_nodo = total_slots / total_masters;

    for (index, (replica_id, replica_cfg)) in replicas.iter().enumerate() {
        let master_idx = index % total_masters;
        let (master_id, _master_cfg) = masters[master_idx];

        let start = master_idx * slots_por_nodo;
        let end = if master_idx == total_masters - 1 {
            total_slots
        } else {
            (master_idx + 1) * slots_por_nodo
        };
        let slots: Vec<u16> = (start as u16..end as u16).collect();

        let direccion_replica = format!("{}:{}", replica_cfg.ip, replica_cfg.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0);
        let _ = bus.conectar_a(replica_id, &direccion_replica);

        bus.enviar_a(
            replica_id,
            &Mensaje::AssignReplica {
                replica_id: (*replica_id).clone(),
                master_id: (*master_id).clone(),
            },
            None,
        );

        bus.enviar_a(replica_id, &Mensaje::AssignSlots(slots.clone()), None);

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
