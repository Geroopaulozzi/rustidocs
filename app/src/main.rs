//! Punto de entrada de la aplicación gráfica RustiDocs.
//!
//! Esta aplicación utiliza `eframe` (basado en `egui`) para proporcionar
//! una interfaz gráfica de usuario que permite crear, editar y sincronizar
//! documentos colaborativos en tiempo real a través de un Redis Cluster.

mod app;
mod components;
mod state;
mod vistas;

/// Inicia la aplicación gráfica de escritorio.
///
/// Crea una instancia de `eframe::NativeOptions` con la configuración por defecto
/// y lanza la ventana principal, instanciando el `AppUI` definido en el módulo `app`.
///
/// # Errores
///
/// Puede retornar un `eframe::Error` si la ventana no puede iniciarse correctamente.
///
fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions::default();

    eframe::run_native(
        "Redis Cluster UI", // Título de la ventana
        options,
        Box::new(|_cc| Box::new(crate::app::AppUI::default())),
    )
}
