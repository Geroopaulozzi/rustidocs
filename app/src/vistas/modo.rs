use eframe::egui::{self, Context};
use crate::state::{AppState, Vista};
use crate::components::header_nodo::mostrar_encabezado;

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);

        ui.heading("¿Qué modo querés usar?");
        ui.add_space(10.0);

        if ui.button("🖥️  Consola de comandos").clicked() {
            state.vista_actual = Vista::Consola;
        }

        if ui.button("📁  Archivos colaborativos").clicked() {
            state.vista_actual = Vista::Editor;
        }
    });
}