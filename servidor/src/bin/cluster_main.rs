use servidor::cluster;
use servidor::config::Config;

fn main() {
    let config = Config::load("redis.conf").expect("Error cargando config");

    println!("Iniciando cluster con {} masters desde puerto base {}", config.cantidad_masters, config.port_base);

    let (_bus, _nodos) = cluster::redis_cluster_bootstrap::inicializar_cluster_con_bus(
        config.cantidad_masters, 
        config.port_base
    );

    loop {
        std::thread::park();
    }
}
