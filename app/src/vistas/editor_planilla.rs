use crate::components::calculadora::evaluar_formula;
use crate::state::AppState;
use common::element::Element;
use eframe::egui::{self, Context, Grid, ScrollArea, TextEdit};
use egui::{Color32, RichText};
use rand::{Rng, thread_rng};

/// Muestra la vista del editor de planillas colaborativo.
/// Sincroniza el contenido con el cliente Redis y publica ediciones.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    if state.documento_activo {
        sincronizar_planilla(ctx, state);
    }
    if let Ok(mut cliente) = state.cliente.lock() {
        match &cliente.hilo_escucha {
            Some(handle) => {
                if handle.is_finished() {
                    cliente.cerrar_conexion_actual();
                    while !state.nodos.is_empty() {
                        let mut rng = thread_rng();
                        let idx = rng.gen_range(0..state.nodos.len()); // índice aleatorio
                        let (_id, direccion) = state.nodos.remove(idx);
                        match cliente.conectar_a_nodo(&direccion) {
                            Ok(_) => _ = cliente.abrir_documento(state.nombre_documento.as_str()),
                            Err(e) => {
                                println!("error: {:?} intentando conectar con el proximo nodo", e);
                            }
                        }
                    }
                }
            }
            None => {}
        }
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
        ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                Grid::new("planilla_grid").striped(true).show(ui, |ui| {
                    ui.label(""); // esquina superior izquierda vacía
                    if let Some(num_columnas) = buffer_local.first().map(|fila| fila.len()) {
                        for j in 0..num_columnas {
                            let letra = ((b'A' + (j % 26) as u8) as char).to_string();
                            ui.label(RichText::new(letra).strong());
                        }
                        ui.end_row();
                    }

                    for (i, fila) in buffer_local.iter_mut().enumerate() {
                        ui.label(RichText::new((i + 1).to_string()).strong());

                        for (j, celda_original) in fila.iter_mut().enumerate() {
                            let esta_activa = state.celda_activa == Some((i, j));

                            if esta_activa {
                                if state.buffer_edicion_celda.is_none() {
                                    state.buffer_edicion_celda = Some(celda_original.clone());
                                }

                                let response =
                                    if let Some(editable) = state.buffer_edicion_celda.as_mut() {
                                        egui::Frame::none()
                                            .stroke(egui::Stroke::new(1.0, Color32::LIGHT_GRAY))
                                            .show(ui, |ui| {
                                                ui.add_sized(
                                                    [60.0, 22.0],
                                                    TextEdit::singleline(editable)
                                                        .id_source("celda_editable"),
                                                )
                                            })
                                            .inner
                                    } else {
                                        continue;
                                    };

                                if response.lost_focus() {
                                    if let Some(contenido_final) = state.buffer_edicion_celda.take()
                                    {
                                        let nuevo_valor = if contenido_final.trim().starts_with('=')
                                        {
                                            evaluar_formula(&contenido_final, &buffer_inmutable)
                                                .unwrap_or_else(|| "ERROR".to_string())
                                        } else {
                                            contenido_final.clone()
                                        };

                                        *celda_original = nuevo_valor.clone();
                                        state.celda_activa = None;
                                        procesar_edicion(state, i, j, &nuevo_valor);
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
                                        let r = ui.add_sized(
                                            [60.0, 22.0],
                                            egui::Button::new(texto).frame(false),
                                        );
                                        response = Some(r);
                                    });

                                if let Some(r) = response {
                                    if r.clicked() {
                                        if let Some((prev_i, prev_j)) = state.celda_activa {
                                            if let Some(buffer) = state.buffer_edicion_celda.take()
                                            {
                                                let nuevo_valor = if buffer.trim().starts_with('=')
                                                {
                                                    evaluar_formula(&buffer, &buffer_inmutable)
                                                        .unwrap_or_else(|| "ERROR".to_string())
                                                } else {
                                                    buffer
                                                };

                                                pendiente_de_guardado =
                                                    Some((prev_i, prev_j, nuevo_valor.clone()));
                                                procesar_edicion(
                                                    state,
                                                    prev_i,
                                                    prev_j,
                                                    &nuevo_valor,
                                                );
                                            }
                                        }

                                        state.celda_activa = Some((i, j));
                                        state.buffer_edicion_celda = Some(celda_original.clone());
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
            eprintln!("[ERROR] Falló actualizar contenido parcial: {e}");
        }

        let log_arc = std::sync::Arc::clone(&cliente.log_consola);
        let mensaje = format!("EDIT|{fila}:{columna}|{nuevo}|{id_usuario}");
        let canal = state.nombre_documento.to_string();
        let _ = cliente.publicar_mensaje(&log_arc, &canal, &mensaje);
    }
}

fn salir_del_documento(state: &mut AppState) {
    state.documento_activo = false;

    if let Ok(mut cliente) = state.cliente.lock() {
        cliente.cerrar_documento();
    }

    state.vista_actual = crate::state::Vista::Editor;
}
