use cluster::redis_cluster::Cluster;
use std::thread;
use std::time::Duration;

/// Este test crea 3 nodos, inicia sus buses y se conectan con MEET.
/// Esperamos que todos respondan correctamente con MEET_ACK.
#[test]
fn test_meet_ack_entre_nodos() {
    let cluster = Cluster::inicializar();

    // Levantamos el listener para cada nodo
    for nodo in &cluster.nodos {
        cluster::bus::iniciar_cluster_bus(nodo.info.puerto_cluster, nodo.info.id.clone());
    }

    thread::sleep(Duration::from_millis(500));

    // Nodo A envía MEET a los otros dos
    let nodo_a = &cluster.nodos[0];
    let nodo_b = &cluster.nodos[1];
    let nodo_c = &cluster.nodos[2];

    let ack_b = cluster::peer::enviar_meet("127.0.0.1", nodo_b.info.puerto_cluster, &nodo_a.info.id);
    let ack_c = cluster::peer::enviar_meet("127.0.0.1", nodo_c.info.puerto_cluster, &nodo_a.info.id);

    assert!(ack_b.unwrap_or_default().contains("MEET_ACK"));
    assert!(ack_c.unwrap_or_default().contains("MEET_ACK"));
}
