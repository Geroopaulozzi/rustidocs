//! Punto de entrada del servidor Redis.
//! Este binario espera como argumento la ruta a un archivo de configuración `redis.conf`.
//! A partir de ese archivo, inicializa y ejecuta el servidor TCP.

use servidor::server;
use std::env;
use std::process::ExitCode;

/// Función principal del programa.
/// 
/// # Uso
/// ```sh
/// ./tcp-server ./config/redis.conf
/// ```
/// 
/// Lee la ruta del archivo de configuración desde los argumentos, y lanza el servidor.
/// Si no se proporciona el archivo, o si ocurre un error al iniciar el servidor, retorna un `ExitCode` de error.
/// 
/// # Retorna
/// - `ExitCode::SUCCESS` si el servidor se inicia correctamente.
/// - `ExitCode::from(1)` si ocurre algún error.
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
