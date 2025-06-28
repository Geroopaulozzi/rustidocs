use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use eframe::egui::{self, Context};

/// Muestra la vista para crear un nuevo documento de texto o abrir el editor de planillas.
///
/// Esta pantalla permite al usuario ingresar un nombre para un nuevo documento de texto,
/// y delega al ClienteRedis la creación del documento, suscripción y publicación de mensajes.
pub fn vista_crear_documento(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        ui.vertical_centered(|ui| {
            ui.heading("📝 Crear nuevo documento de texto");
            ui.add_space(10.0);

            ui.horizontal(|ui| {
                ui.label("Nombre del archivo:");
                ui.text_edit_singleline(&mut state.nombre_documento);
            });

            ui.add_space(10.0);

            if ui.button("📄 Crear y editar").clicked() {
                let nombre = state.nombre_documento.trim();
                if nombre.is_empty() {
                    if let Ok(cliente) = state.cliente.lock() {
                        cliente.log("Nombre de archivo no puede estar vacío.");
                    }
                    return;
                }

                if let Ok(mut cliente) = state.cliente.lock() {
                    match cliente.crear_documento_texto(nombre) {
                        Ok(rx) => {
                            state.rx_mensajes = Some(rx);
                            state.buffer_edicion.clear();
                            state.vista_actual = Vista::EditorTxt;
                        }
                        Err(err) => {
                            cliente.log(&format!("Error al crear documento: {}", err));
                        }
                    }
                }
            }
            ui.add_space(10.0);

            if ui.button("📊 Crear y editar planilla").clicked() {
                state.vista_actual = Vista::EditorPlanilla;
            }

            boton_volver_al_menu(ui, state);
        });
    });
}
