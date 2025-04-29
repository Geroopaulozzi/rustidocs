mod config;
mod logger;
mod server;
mod parser;
mod infrastructure;

fn main() {
    let cfg = std::env::args().nth(1)
        .expect("Uso: tcp-server <path/to/redis.conf>");
    if let Err(e) = server::start(&cfg) {
        eprintln!("Error: {}", e);
        std::process::exit(1);
    }
}
