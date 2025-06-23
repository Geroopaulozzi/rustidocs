use egui::{Color32, Ui};

pub fn mostrar_mensaje_error(ui: &mut Ui, mensaje: &str) {
    ui.colored_label(Color32::RED, mensaje);
}
