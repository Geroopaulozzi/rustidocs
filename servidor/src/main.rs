use servidor::server;
use std::env;
use std::process::ExitCode;

fn main() -> ExitCode {
    let cfg = match env::args().nth(1) {
        Some(c) => c,
        None => {
            eprintln!("Uso: tcp-server <path/to/redis.conf>");
            return ExitCode::from(1);
        }
    };

    if let Err(e) = server::start(&cfg) {
        eprintln!("Error al iniciar el servidor: {}", e);
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
