use crate::state::{AppState, Vista};
use eframe::egui::Ui;

pub fn boton_volver_al_menu(ui: &mut Ui, state: &mut AppState) {
    ui.separator();
    if ui.button("⬅ Volver al menú principal").clicked() {
        state.modo_pubsub_consola = false;
        state.input_consola.clear();

        // Desuscribirse de todos los canales
        if let Ok(mut cliente) = state.cliente.lock() {
            cliente.desuscribirse_de_todo();

            // Limpiar historial
            if let Ok(mut log) = cliente.log_consola.lock() {
                log.clear();
            }
        }

        // Volver a la vista de selección de modo
        state.vista_actual = Vista::Editor;
    }
}
