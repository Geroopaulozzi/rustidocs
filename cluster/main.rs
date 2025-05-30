mod cluster;

use cluster::cluster::Cluster;

fn main() {
    let cluster = Cluster::inicializar();
    cluster.imprimir_topologia();

    // Futuro: iniciar protocolo gossip o distribuir slots
}

