use crate::components::{header_nodo::mostrar_encabezado, volver_al_menu::boton_volver_al_menu};
use crate::state::{AppState, Vista};
use eframe::egui::{self, Context};

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    use egui::TextEdit;

    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);

        ui.heading(format!("✏ Editando documento: {}", state.nombre_documento));

        if ui.button("⬅ Salir del documento").clicked() {
            state.cliente.desuscribirse_de_todo();
            state.vista_actual = Vista::Editor;
            return;
        }

        ui.separator();
        ui.label("Contenido:");
        let mut contenido = state
            .cliente
            .obtener_contenido_documento(&state.nombre_documento);
        let mut editado = false;

        let editor = TextEdit::multiline(&mut state.buffer_edicion)
            .desired_rows(20)
            .lock_focus(true)
            .frame(true);

        let response = ui.add(editor);
        if response.changed() {
            editado = true;
        }

        if editado {
            // TODO: enviar cambios por Pub/Sub
            state
                .cliente
                .actualizar_contenido_documento(&state.nombre_documento, &contenido);
            state
                .cliente
                .enviar_edicion_pubsub(&state.nombre_documento, &contenido);
        }
    });
}

