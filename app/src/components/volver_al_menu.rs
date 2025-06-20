use eframe::egui::{self, Ui};
use crate::state::{AppState, Vista};

pub fn boton_volver_al_menu(ui: &mut Ui, state: &mut AppState) {
    ui.separator();
    if ui.button("⬅ Volver al menú principal").clicked() {
        state.modo_pubsub_consola = false;
        state.cliente.desuscribirse_de_todo();
        state.vista_actual = Vista::Modo;
    }
}