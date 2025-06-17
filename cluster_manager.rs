use servidor::cluster::bus::Mensaje;
use servidor::cluster::cluster_bus::ClusterBus;
use servidor::cluster::nodo_info::NodoInfo;
use servidor::config::NodoConfig;

use std::net::IpAddr;
use std::thread::sleep;
use std::time::Duration;
use std::fs;
use std::path::Path;

fn main() {
    println!("Iniciando Cluster Manager...");

    // Cargamos todos los nodos desde sus redis.conf individuales:
    let nodos = cargar_nodos_desde_configs("./nodos/");

    // Primera fase: Enviamos MEET a todos los nodos
    for (id_a, nodo_a) in &nodos {
        let direccion_a = format!("{}:{}", nodo_a.ip, nodo_a.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0);  // 0 para no bindear

        bus.conectar_a(id_a, &direccion_a);

        for (id_b, nodo_b) in &nodos {
            if id_a != id_b {
                let info_b = NodoInfo::new(
                    &nodo_b.node_id,
                    nodo_b.ip,
                    nodo_b.puerto_clientes,
                    nodo_b.puerto_cluster,
                    nodo_b.es_master,
                );
                bus.enviar_a(id_a, &Mensaje::Meet(info_b));
            }
        }
    }

    println!("Todos los MEET enviados.");
    sleep(Duration::from_secs(2)); // esperamos que propaguen los MEET

    // Segunda fase: asignamos slots equitativamente
    asignar_slots(&nodos);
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

fn asignar_slots(nodos: &Vec<(String, NodoConfig)>) {
    let masters: Vec<_> = nodos.iter().filter(|(_, cfg)| cfg.es_master).collect();

    let total_slots = 16384;
    let slots_por_nodo = total_slots / masters.len();

    for (i, (id, cfg)) in masters.iter().enumerate() {
        let start = i * slots_por_nodo;
        let end = if i == masters.len() - 1 { total_slots } else { (i + 1) * slots_por_nodo };

        let slots: Vec<u16> = (start as u16..end as u16).collect();

        let direccion = format!("{}:{}", cfg.ip, cfg.puerto_cluster);
        let bus = ClusterBus::nuevo("manager".to_string(), 0);
        bus.conectar_a(id, &direccion);
        bus.enviar_a(id, &Mensaje::AssignSlots(slots));

        println!("Asignados slots {}..{} al nodo {}", start, end - 1, id);
    }

    println!("Asignación de slots completa.");
}
