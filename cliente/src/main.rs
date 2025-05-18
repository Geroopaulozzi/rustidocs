//! Punto de entrada de la aplicación cliente Redis con interfaz gráfica usando `eframe`.
//!
//! Este cliente permite conectarse a un servidor Redis personalizado, enviar comandos
//! y visualizar respuestas de forma interactiva.

mod app;
mod network;
mod ui;
mod utils;

use app::RedisApp;
use eframe::NativeOptions;

/// Función principal que lanza la aplicación GUI utilizando `eframe`.
///
/// # Errores
/// Puede fallar si no se puede crear la ventana o inicializar la interfaz gráfica.
fn main() -> eframe::Result<()> {
    let options = NativeOptions::default();
    eframe::run_native(
        "Cliente Redis",
        options,
        Box::new(|_cc| Box::new(RedisApp::default())),
    )
}
