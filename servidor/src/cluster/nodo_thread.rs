use std::sync::{Arc, Mutex, mpsc::Receiver};
use std::time::{Duration, Instant};
use crate::cluster::bus::{Bus, Mensaje};
use crate::cluster::nodo::Nodo; 
use crate::cluster::nodo_info::{Estado, NodoInfo};

const TIMEOUT_MS: u128 = 3000;
const INTERVALO_GOSSIP_MS: u64 = 100;

pub fn run_nodo(nodo: Arc<Mutex<Nodo>>, rx: Receiver<Mensaje>, mut bus: Bus) {
    let mut ultimo_gossip = Instant::now();
    let intervalo_gossip = Duration::from_millis(INTERVALO_GOSSIP_MS);

    loop {
        procesar_mensajes(&nodo, &rx, &mut bus);
        verificar_fallos(&nodo, &mut bus);
        ejecutar_gossip(&nodo, &mut bus, &mut ultimo_gossip, intervalo_gossip);
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn procesar_mensajes(nodo: &Arc<Mutex<Nodo>>, rx: &Receiver<Mensaje>, bus: &mut Bus) {
    while let Ok(msg) = rx.try_recv() {
        match msg {
            Mensaje::Meet(info) => manejar_meet(nodo, info),
            Mensaje::Ping { from, known_nodes } => manejar_ping(nodo, from, known_nodes, bus),
            Mensaje::Pong { from } => manejar_pong(nodo, from),
            Mensaje::FailoverPromote { from } => manejar_promocion(nodo, from),
        }
    }
}

fn manejar_meet(nodo: &Arc<Mutex<Nodo>>, info: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] Recibí MEET de {}", n.info.id, info.id);
        n.tabla_nodos.insert(info.id.clone(), info);
    }
}

fn manejar_ping(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo, known_nodes: Vec<NodoInfo>, bus: &mut Bus) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] Recibí PING de {}", n.info.id, from.id);
        n.tabla_nodos.insert(from.id.clone(), from.clone());

        for otro in known_nodes {
            if otro.id != n.info.id && !n.tabla_nodos.contains_key(&otro.id) {
                println!("[{}] Agrego {} a tabla_nodos por gossip", n.info.id, otro.id);
                n.tabla_nodos.insert(otro.id.clone(), otro);
            }
        }

        bus.enviar_a(&from.id, Mensaje::Pong { from: n.info.clone() });
    }
}

fn manejar_pong(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] PONG de {}", n.info.id, from.id);
        if let Some(entry) = n.tabla_nodos.get_mut(&from.id) {
            entry.estado = Estado::Active;
            entry.ultimo_ping = Instant::now();
        } else {
            n.tabla_nodos.insert(from.id.clone(), from);
        }
    }
}

fn manejar_promocion(nodo: &Arc<Mutex<Nodo>>, from: NodoInfo) {
    if let Ok(mut n) = nodo.lock() {
        println!("[{}] PROMOTE: {} es ahora master", n.info.id, from.id);
        n.tabla_nodos.insert(from.id.clone(), from);
    }
}

fn verificar_fallos(nodo: &Arc<Mutex<Nodo>>, bus: &mut Bus) {
    if let Ok(mut n) = nodo.lock() {
        let now = Instant::now();
        let mut candidatos = vec![];
        let id_nodo_actual = n.info.id.clone();

        for (id, info) in n.tabla_nodos.iter_mut() {
            if now.duration_since(info.ultimo_ping).as_millis() > TIMEOUT_MS && info.estado != Estado::Fail {
                println!("[{}] Marca {} como FAIL", id_nodo_actual, id);
                info.estado = Estado::Fail;
                candidatos.push(id.clone());
            }
        }

        for id in candidatos {
            if n.replicas.iter().any(|r| r.id == id) && !n.info.es_master {
                println!("[{}] Promoción automática: era réplica de {}", n.info.id, id);
                n.info.es_master = true;
                n.replicas.clear();
                bus.broadcast(&n.info.id, Mensaje::FailoverPromote { from: n.info.clone() });
            }
        }
    }
}

fn ejecutar_gossip(nodo: &Arc<Mutex<Nodo>>, bus: &mut Bus, ultimo_gossip: &mut Instant, intervalo: Duration) {
    if ultimo_gossip.elapsed() < intervalo {
        return;
    }
    *ultimo_gossip = Instant::now();

    let conocidos = if let Ok(n) = nodo.lock() {
        n.tabla_nodos
            .values()
            .filter(|info| info.id != n.info.id)
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![]
    };

    if let Some(destino) = conocidos.last() {
        if let Ok(n) = nodo.lock() {
            let known_subset = n.tabla_nodos
                .values()
                .filter(|info| info.id != n.info.id && info.id != destino.id)
                .cloned()
                .take(3)
                .collect();

            println!("[{}] Enviando PING a {}", n.info.id, destino.id);
            bus.enviar_a(&destino.id, Mensaje::Ping {
                from: n.info.clone(),
                known_nodes: known_subset,
            });
        }
    }
}
