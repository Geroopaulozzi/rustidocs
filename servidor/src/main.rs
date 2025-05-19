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
    let banner = r#"


                                        ___
                                       /\_ \
  ___      __       ___ ___       __   \//\ \                ___      __       ____     __
 /'___\  /'__`\   /' __` __`\   /'__`\   \ \ \              /'___\  /'__`\    /',__\  /'__`\
/\ \__/ /\ \L\.\_ /\ \/\ \/\ \ /\  __/    \_\ \_           /\ \__/ /\ \L\.\_ /\__, `\/\  __/
\ \____\\ \__/.\_\\ \_\ \_\ \_\\ \____\   /\____\          \ \____\\ \__/.\_\\/\____/\ \____\
 \/____/ \/__/\/_/ \/_/\/_/\/_/ \/____/   \/____/  _______  \/____/ \/__/\/_/ \/___/  \/____/
                                                  /\______\
                                                  \/______/

"#;
    println!("\x1b[32m{}\x1b[0m", banner);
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
