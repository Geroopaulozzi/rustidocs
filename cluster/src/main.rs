mod redis_cluster;
mod nodo;
mod nodo_info;
mod bus;
mod peer;

use redis_cluster::Cluster;



fn main() {
    let cluster = Cluster::inicializar();
    cluster.imprimir_topologia();
    cluster.conectar_nodos();

    std::thread::sleep(std::time::Duration::from_secs(3));
}
