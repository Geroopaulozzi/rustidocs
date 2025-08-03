use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::documento::TipoDocumento;
use eframe::egui::{self, Context};

pub fn vista_crear_documento(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        ui.vertical_centered(|ui| {
            ui.heading("📝 Crear nuevo documento");
            ui.add_space(10.0);

            ui.horizontal(|ui| {
                ui.label("Tema:");
                ui.text_edit_singleline(&mut state.tema);
            });

            ui.horizontal(|ui| {
                ui.label("Nombre del archivo:");
                ui.text_edit_singleline(&mut state.nombre_documento);
            });

            ui.add_space(10.0);

            // Selector de tipo de documento
            ui.horizontal(|ui| {
                ui.label("Tipo de documento:");
                if ui
                    .selectable_label(
                        matches!(state.tipo_documento_creacion, TipoDocumento::Texto),
                        "📝 Texto",
                    )
                    .clicked()
                {
                    state.tipo_documento_creacion = TipoDocumento::Texto;
                }
                if ui
                    .selectable_label(
                        matches!(state.tipo_documento_creacion, TipoDocumento::Planilla),
                        "📊 Planilla",
                    )
                    .clicked()
                {
                    state.tipo_documento_creacion = TipoDocumento::Planilla;
                }
            });

            ui.add_space(10.0);

            if ui.button("🚀 Crear y editar").clicked() {
                let nombre = state.nombre_documento.trim();
                let tema = state.tema.trim();
                if nombre.is_empty() || tema.is_empty() {
                    if let Ok(cliente) = state.cliente.lock() {
                        cliente.log("El tema y el nombre del documento no pueden estar vacíos.");
                    }
                    return;
                }

                let nombre_completo = format!("{tema}:{nombre}");
                let cliente_arc = state.cliente.clone();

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
                    cliente.crear_documento(&nombre_completo, state.tipo_documento_creacion)
                };

                match resultado_crear {
                    Ok(_) => {
                        state.documento_activo = true;
                        state.buffer_edicion.clear();
                        state.nombre_documento = nombre.to_string();
                        state.vista_actual = match state.tipo_documento_creacion {
                            TipoDocumento::Texto => Vista::EditorTxt,
                            TipoDocumento::Planilla => Vista::EditorPlanilla,
                        };
                    }
                    Err(err) => {
                        if let Ok(cliente) = cliente_arc.lock() {
                            cliente.log(&format!("Error al crear documento: {}", err));
                        }
                    }
                }
            }

            boton_volver_al_menu(ui, state);
        });
    });
}
