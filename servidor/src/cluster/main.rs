
mod bus;
mod nodo;
mod nodo_info;
mod cluster;
mod nodo_thread;

fn main() {
    let _bus = cluster::inicializar_cluster_con_bus(3);
    std::thread::sleep(std::time::Duration::from_secs(10)); // para ver el output
}
