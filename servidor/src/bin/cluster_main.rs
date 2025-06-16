use servidor::cluster;

fn main() {
    let (_bus, _nodos) = cluster::inicializar_cluster_con_bus(3);

    loop {
        std::thread::park();
    }
}
