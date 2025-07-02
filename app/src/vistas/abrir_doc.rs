use crate::components::mensajes::mostrar_mensaje_error;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::element::Element;
use egui::Context;

/// Muestra la vista para abrir un documento de texto o acceder al editor de planillas.
/// Muestra la vista para abrir un documento de texto o acceder al editor de planillas.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        boton_volver_al_menu(ui, state);

        ui.heading("Abrir documento existente");

        ui.label("Ingresá el nombre del documento a abrir:");

        let input = &mut state.nombre_documento;
        ui.text_edit_singleline(input);

        ui.add_space(10.0);

        if ui.button("🔍 Abrir documento").clicked() {
            let nombre = input.trim();
            if nombre.is_empty() {
                mostrar_mensaje_error(ui, "El nombre del documento no puede estar vacío.");
                return;
            }

            // Tomar lock solo para clonar la referencia al cliente, no para operaciones de red:
            let cliente_arc = state.cliente.clone();

            // Realizar operaciones de red FUERA del lock de la vista principal:
            let resultado_abrir = {
                let mut cliente = match cliente_arc.lock() {
                    Ok(c) => c,
                    Err(_) => {
                        mostrar_mensaje_error(ui, "No se pudo lockear el cliente.");
                        return;
                    }
                };
                cliente.abrir_documento(nombre)
            };

            match resultado_abrir {
                Ok(Some(contenido)) => {
                    println!("[INFO] Documento '{}' cargado correctamente.", nombre);
                    state.documento_activo = true;
                    // Actualizar el estado de la aplicación SIN lock sobre cliente
                    state.buffer_edicion = match contenido {
                        Element::RedisString(s) => s,
                        _ => {
                            mostrar_mensaje_error(ui, "El contenido del documento no es texto.");
                            return;
                        }
                    };
                    state.nombre_documento = nombre.to_string();
                    state.vista_actual = Vista::EditorTxt;
                }
                Ok(None) => {
                    mostrar_mensaje_error(ui, "El documento no existe o está vacío.");
                }
                Err(e) => {
                    mostrar_mensaje_error(ui, &format!("Error al abrir el documento: {}", e));
                }
            }
        }

        ui.add_space(10.0);

        if ui.button("📊 Abrir planilla").clicked() {
            state.vista_actual = Vista::EditorPlanilla;
        }
    });
}
