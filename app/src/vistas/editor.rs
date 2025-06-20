use egui::Context;
use crate::state::AppState;
use crate::components::header_nodo::mostrar_encabezado;
use crate::components::volver_al_menu::boton_volver_al_menu;

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);
        boton_volver_al_menu(ui, state);

        ui.heading("Editor colaborativo");

        ui.label("Esta vista mostrará el contenido del documento compartido.");
        ui.label("Más adelante podés conectar esto con Pub/Sub y edición en vivo.");
    });
}
