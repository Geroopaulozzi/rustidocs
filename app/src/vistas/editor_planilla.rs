use crate::state::AppState;
use eframe::egui::{self, Context, Grid, ScrollArea, TextEdit};
use common::element::Element;
use crate::components::calculadora::evaluar_formula;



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
        ui.label("Contenido de la planilla (editable):");

        let mut buffer_local = state.buffer_planilla.clone();

        let buffer_inmutable = buffer_local.clone();
        let num_columnas = buffer_local.first().map_or(0, |fila| fila.len());

        // ✅ Cabecera superior: letras de columna (fuera del scroll)
        ui.horizontal(|ui| {
            ui.label(""); // esquina superior izquierda vacía
            for col in 0..num_columnas {
                let letra_col = ((b'A' + (col as u8)) as char).to_string();
                ui.label(letra_col);
            }
        });

        ui.separator();

        // ⬇ Planilla con Scroll, solo para el contenido editable
        ScrollArea::vertical().show(ui, |ui| {
            ScrollArea::horizontal().show(ui, |ui| {
                Grid::new("planilla_grid").striped(true).show(ui, |ui| {
                    for (i, fila) in buffer_local.iter_mut().enumerate() {
                        ui.label(format!("{}", i + 1)); // número de fila al costado

                        for (j, celda_original) in fila.iter_mut().enumerate() {
                            let resultado = if celda_original.trim().starts_with('=') {
                                evaluar_formula(celda_original, &buffer_inmutable)
                                    .unwrap_or_else(|| "ERROR".to_string())
                            } else {
                                celda_original.clone()
                            };

                            let mut editable = celda_original.clone();

                            let response = ui.add(TextEdit::singleline(&mut editable).desired_width(60.0));

                            if response.changed() {
                                *celda_original = editable.clone();
                                procesar_edicion(state, i, j, &editable);
                            } else {
                                ui.label(resultado);
                            }
                        }

                        ui.end_row();
                    }
                });
            });
        });

        // ✅ Actualizar buffer local en el estado
        state.buffer_planilla = buffer_local;

        ui.separator();
        ui.label("⚠ Cambios se sincronizan automáticamente.");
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
