use crate::components::header_nodo::mostrar_encabezado;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::AppState;
use crate::state::Vista;
use egui::Context;

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);
        boton_volver_al_menu(ui, state);

        ui.heading("Bienvenido a RustiDocs");

        ui.label("Seleccioná una opción para editar o crear un documento.");

        ui.add_space(10.0);

        if ui
            .button("📄 Crear y editar nuevo documento de texto")
            .clicked()
        {
            state.vista_actual = Vista::CrearDoc;
        }

        if ui
            .button("📂 Abrir documento existente")
            .clicked()
        {
            state.vista_actual = Vista::AbrirDoc;
        }
        // Más adelante podés agregar abrir documentos existentes, planillas, etc.
    });
}
