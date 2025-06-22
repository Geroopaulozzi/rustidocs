use crate::state::AppState;
use egui::Ui;

pub fn mostrar_encabezado(ui: &mut Ui, state: &AppState) {
    if let Some(nodo_id) = &state.nodo_conectado {
        ui.horizontal(|ui| {
            ui.label(format!("Conectado a nodo: {}", nodo_id));
        });
        ui.separator();
    }
}
