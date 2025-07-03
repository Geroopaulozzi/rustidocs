use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::AppState;
use eframe::egui::{self, Context, Grid, ScrollArea, TextEdit};

/// Muestra la vista del editor de planillas colaborativo.
/// Sincroniza el contenido con el cliente Redis y publica ediciones.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        ui.heading(format!("📊 Editando planilla: {}", state.nombre_documento));

        if ui.button("⬅ Salir de la planilla").clicked() {
            salir_del_documento(state);
            return;
        }

        ui.separator();
        ui.label("Contenido de la planilla (editable):");

        // SACAR el buffer localmente para evitar el borrow de state
        let mut buffer_local = state.buffer_planilla.clone();

        ScrollArea::vertical().show(ui, |ui| {
            ScrollArea::horizontal().show(ui, |ui| {
                Grid::new("planilla_grid").striped(true).show(ui, |ui| {
                    for (i, fila) in buffer_local.iter_mut().enumerate() {
                        for (j, celda) in fila.iter_mut().enumerate() {
                            let response = ui.add(TextEdit::singleline(celda).desired_width(60.0));
                            if response.changed() {
                                procesar_edicion(state, i, j, celda);
                            }
                        }
                        ui.end_row();
                    }
                });
            });
        });

        // VOLVER a guardar el buffer local en el AppState al final
        state.buffer_planilla = buffer_local;

        ui.separator();
        ui.label("⚠ Cambios se sincronizan automáticamente.");
    });
}


/// Publica la edición de la celda editada por el usuario.
fn procesar_edicion(state: &mut AppState, fila: usize, columna: usize, nuevo: &str) {
    if !state.documento_activo {
        return;
    }

    if let Ok(mut cliente) = state.cliente.lock() {
        let id_usuario = cliente.id.clone();
        if let Err(e) = cliente.actualizar_contenido_parcial(fila, columna, nuevo) {
            eprintln!("[ERROR] Falló actualizar contenido parcial: {}", e);
        }

        let log_arc = std::sync::Arc::clone(&cliente.log_consola);
        let mensaje = format!("EDIT|{}:{}|{}|{}", fila, columna, nuevo, id_usuario);
        let _ = cliente.publicar_mensaje(&log_arc, &state.nombre_documento, &mensaje);
    }
}

fn salir_del_documento(state: &mut AppState) {
    state.documento_activo = false;

    if let Ok(mut cliente) = state.cliente.lock() {
        cliente.cerrar_documento();
    }

    state.vista_actual = crate::state::Vista::Editor;
}

