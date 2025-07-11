use crate::components::calculadora::evaluar_formula;
use crate::state::AppState;
use common::element::Element;
use eframe::egui::{self, Context, Grid, ScrollArea, TextEdit};
use egui::{Color32, RichText};


/// Muestra la vista del editor de planillas colaborativo.
/// Sincroniza el contenido con el cliente Redis y publica ediciones.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    if state.documento_activo {
        sincronizar_planilla(ctx, state);
    }

    egui::CentralPanel::default().show(ctx, |ui| {
        ui.heading(format!("📊 Editando planilla: {}", state.nombre_documento));

        if ui.button("⬅ Salir de la planilla").clicked() {
            salir_del_documento(state);
            return;
        }

        ui.separator();
        ui.label("Contenido de la planilla:");

        let mut buffer_local = state.buffer_planilla.clone();
        let buffer_inmutable = buffer_local.clone();

        ui.separator();
        let mut pendiente_de_guardado: Option<(usize, usize, String)> = None;

        // ⬇ Planilla con Scroll horizontal y vertical
        ScrollArea::both().auto_shrink([false, false]).show(ui, |ui| {
            Grid::new("planilla_grid").striped(true).show(ui, |ui| {
                for (i, fila) in buffer_local.iter_mut().enumerate() {
                    for (j, celda_original) in fila.iter_mut().enumerate() {
                        let esta_activa = state.celda_activa == Some((i, j));

                        if esta_activa {
                            let mut editable = celda_original.clone();
                            let mut response = None;

                            egui::Frame::none()
                                .stroke(egui::Stroke::new(1.0, Color32::LIGHT_GRAY))
                                .show(ui, |ui| {
                                    let r = ui.add_sized([60.0, 22.0], TextEdit::singleline(&mut editable));
                                    r.request_focus();
                                    response = Some(r);
                                });

                            if let Some(r) = response {
                                if r.changed() {
                                    let nuevo_valor = if editable.trim().starts_with('=') {
                                        evaluar_formula(&editable, &buffer_inmutable)
                                            .unwrap_or_else(|| "ERROR".to_string())
                                    } else {
                                        editable.clone()
                                    };

                                    *celda_original = nuevo_valor.clone();
                                    procesar_edicion(state, i, j, &nuevo_valor);
                                }

                                if !r.has_focus() {
                                    state.celda_activa = None;
                                }
                            }
                        } else {
                            let valor = celda_original.clone();
                            let mut texto = RichText::new(valor);

                            if state.celda_activa == Some((i, j)) {
                                texto = texto.background_color(Color32::DARK_GRAY);
                            }

                            let mut response = None;

                            egui::Frame::none()
                                .stroke(egui::Stroke::new(1.0, Color32::GRAY))
                                .show(ui, |ui| {
                                    let r = ui.add_sized([60.0, 22.0], egui::Button::new(texto).frame(false));
                                    response = Some(r);
                                });

                            if let Some(r) = response {
                                if r.clicked() {
                                    state.celda_activa = Some((i, j));
                                    ctx.request_repaint();
                                }
                            }
                        }
                    }

                    ui.end_row();
                }
            });

                if let Some((i, j, nuevo)) = pendiente_de_guardado {
                    buffer_local[i][j] = nuevo;
                }

            // ✅ Actualizar el buffer local en el estado
            state.buffer_planilla = buffer_local;
        });

        ui.separator();
    });
}

/// Sincroniza el buffer de planilla con el contenido del documento en el cliente Redis.
fn sincronizar_planilla(ctx: &Context, state: &mut AppState) {
    if !state.documento_activo {
        return;
    }

    ctx.request_repaint_after(std::time::Duration::from_millis(100));

    if let Ok(cliente) = state.cliente.lock() {
        if let Ok(doc_guard) = cliente.documento_actual.lock() {
            if let Some(doc) = doc_guard.as_ref() {
                if let Element::List(lista) = &doc.contenido {
                    let nuevo_buffer: Vec<Vec<String>> = lista
                        .iter()
                        .map(|fila| {
                            if let Element::List(celdas) = fila {
                                celdas.iter().map(|e| e.to_string()).collect()
                            } else {
                                vec![]
                            }
                        })
                        .collect();

                    if nuevo_buffer != state.buffer_planilla {
                        state.buffer_planilla = nuevo_buffer;
                        ctx.request_repaint();
                    }
                }
            }
        }
    }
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
