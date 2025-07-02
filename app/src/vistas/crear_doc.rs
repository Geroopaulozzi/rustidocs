use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use eframe::egui::{self, Context};

/// Muestra la vista para crear un nuevo documento de texto o abrir el editor de planillas.
///
/// Esta pantalla permite al usuario ingresar un nombre para un nuevo documento de texto,
/// y delega al ClienteRedis la creación del documento, suscripción y publicación de mensajes.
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
                        cliente.log("El nombre del documento no puede estar vacío.");
                    }
                    return;
                }

                // Tomar lock solo para clonar la referencia al cliente
                let cliente_arc = state.cliente.clone();

                // Realizar operación de red fuera del lock del estado principal
                let resultado_crear = {
                    let mut cliente = match cliente_arc.lock() {
                        Ok(c) => c,
                        Err(_) => {
                            if let Ok(cliente) = cliente_arc.lock() {
                                cliente
                                    .log("No se pudo lockear el cliente para crear el documento.");
                            }
                            return;
                        }
                    };
                    cliente.crear_documento_texto(nombre)
                };

                match resultado_crear {
                    Ok(_) => {
                        state.documento_activo = true;
                        state.buffer_edicion.clear();
                        state.vista_actual = Vista::EditorTxt;
                    }
                    Err(err) => {
                        if let Ok(cliente) = cliente_arc.lock() {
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
