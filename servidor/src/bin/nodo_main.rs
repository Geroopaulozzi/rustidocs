// servidor/src/cluster/nodo_main.rs

use crate::cluster::nodo::Nodo;
use crate::cluster::nodo_info::NodoInfo;
use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::nodo_runner::run_nodo;
use crate::config::NodoConfig;

use std::env;
use std::sync::Arc;

pub fn main() {
    // Argumento: path al redis.conf de cada nodo
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Uso: {} <path/to/redis.conf>", args[0]);
        return;
    }

    // Parseamos config del nodo
    let config = NodoConfig::load(&args[1]).expect("Error cargando configuración");

    // Creamos el nodo con su base de datos (soporte de backup incluído)
    let nodo = Arc::new(Nodo::new_con_backup(
        &config.node_id,
        config.ip,
        config.puerto_clientes,
        config.puerto_cluster,
        config.es_master,
    ));

    // Inicializamos tabla de nodos conocidos (para MEET inicial)
    {
        let mut nodo_mut = nodo.lock().unwrap();
        for (peer_id, peer_ip, peer_port) in &config.nodos_conocidos {
            let info = NodoInfo::new(peer_id, *peer_ip, 0, *peer_port, true);
            nodo_mut.tabla_nodos.insert(peer_id.clone(), info);
        }
    }

    // Inicializamos el ClusterBus
    let bus = Arc::new(ClusterBus::nuevo(config.node_id.clone(), config.puerto_cluster));

    // Ejecutamos el MEET inicial a los peers conocidos
    for (peer_id, ip, puerto_cluster) in &config.nodos_conocidos {
        let direccion = format!("{}:{}", ip, puerto_cluster);
        bus.conectar_a(peer_id, &direccion);
        bus.enviar_a(peer_id, &Mensaje::Meet(nodo.lock().unwrap().info.clone()));
    }

    // Lanzamos el loop principal del nodo distribuido
    run_nodo(nodo, bus);
}
