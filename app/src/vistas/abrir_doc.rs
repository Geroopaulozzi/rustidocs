use crate::components::mensajes::mostrar_mensaje_error;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::{documento::TipoDocumento, element::Element};
use egui::Context;

/// Muestra la vista para abrir un documento de texto o planilla.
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

            let cliente_arc = state.cliente.clone();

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
                Ok(()) => {
                    println!("[INFO] Documento '{}' cargado correctamente.", nombre);
                    state.documento_activo = true;

                    // Consultar tipo del documento activo
                    let tipo_doc = {
                        let cliente_guard = match cliente_arc.lock() {
                            Ok(c) => c,
                            Err(_) => {
                                mostrar_mensaje_error(
                                    ui,
                                    "No se pudo lockear el cliente para obtener el tipo.",
                                );
                                return;
                            }
                        };
                        let doc_guard = match cliente_guard.documento_actual.lock() {
                            Ok(doc) => doc,
                            Err(_) => {
                                mostrar_mensaje_error(
                                    ui,
                                    "No se pudo lockear el documento activo.",
                                );
                                return;
                            }
                        };
                        match &*doc_guard {
                            Some(doc) => doc.tipo_documento,
                            None => {
                                mostrar_mensaje_error(
                                    ui,
                                    "No hay documento activo después de abrir.",
                                );
                                return;
                            }
                        }
                    };

                    // Elegir vista según tipo
                    match tipo_doc {
                        TipoDocumento::Texto => {
                            // Deberías tener contenido actualizado por el mensaje STATE
                            let buffer = {
                                let cliente_guard = cliente_arc.lock().unwrap();
                                let doc_guard = cliente_guard.documento_actual.lock().unwrap();
                                match &*doc_guard {
                                    Some(doc) => match doc.contenido {
                                        Element::RedisString(ref s) => s.clone(),
                                        _ => {
                                            mostrar_mensaje_error(ui, "El contenido no es texto.");
                                            return;
                                        }
                                    },
                                    None => {
                                        mostrar_mensaje_error(ui, "No hay documento activo.");
                                        return;
                                    }
                                }
                            };
                            state.buffer_edicion = buffer;
                            state.vista_actual = Vista::EditorTxt;
                        }
                        TipoDocumento::Planilla => {
                            state.vista_actual = Vista::EditorPlanilla;
                        }
                    }

                    state.nombre_documento = nombre.to_string();
                }
                Err(e) => {
                    mostrar_mensaje_error(ui, &format!("No se pudo abrir el documento: {}", e));
                }
            }
        }

        ui.add_space(10.0);

        if ui.button("📊 Abrir planilla").clicked() {
            state.vista_actual = Vista::EditorPlanilla;
        }
    });
}
