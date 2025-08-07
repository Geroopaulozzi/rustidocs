use crate::components::mensajes::mostrar_mensaje_error;
use crate::state::{AppState, Vista};
use eframe::egui::{self, Context, TextEdit};
use rand::{Rng, thread_rng};
use std::sync::Arc;

/// Vista de edición de documentos de texto colaborativos.
/// Sincroniza automáticamente con el contenido en memoria gestionado por ClienteRedis.
/// Al detectar un cambio en el documento remoto, actualiza el buffer local.
/// Al editar localmente, calcula la diferencia y publica la edición por Pub/Sub.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    if state.documento_activo {
        sincronizar_buffer(ctx, state);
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
                            Ok(_) => {
                                _ = cliente.abrir_documento(state.nombre_documento.as_str());
                                let doc_guard = match cliente.documento_actual.lock() {
                                    Ok(doc) => doc,
                                    Err(_) => {
                                        return;
                                    }
                                };
                                state.buffer_edicion = match &*doc_guard {
                                    Some(doc) => doc.contenido.to_string(),
                                    None => "".to_string(),
                                };
                            }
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
        ui.heading(format!("✏ Editando documento: {}", state.nombre_documento));

        if ui.button("⬅ Salir del documento").clicked() {
            salir_del_documento(state);
            return;
        }

        ui.separator();
        ui.label("🧠 Solicitud a la IA:");

        ui.horizontal(|ui| {
            ui.label("Prompt:");
            ui.text_edit_singleline(&mut state.prompt_llm);
        });

        ui.separator();
        ui.label("Contenido:");

        // Editor de texto y detección de selección
        let editor = TextEdit::multiline(&mut state.buffer_edicion)
            .desired_rows(20)
            .lock_focus(true)
            .frame(true)
            .id_source(format!("editor-{}", state.nombre_documento));

        let output = editor.show(ui); // TextEditOutput
        let response = &output.response;

        // Actualizar coordenadas basadas en selección
        if let Some(range) = output.cursor_range {
            let start = range.primary.ccursor.index;
            let end = range.secondary.ccursor.index.max(start);
            state.coords_llm = format!("{start}:{end}");
        }

        // Mostrar el rango detectado (opcional)
        ui.label(format!("🔍 Selección actual: {}", state.coords_llm));

        // Botón para enviar a LLM
        if ui.button("Enviar a LLM").clicked() {
            if let Ok(mut cliente) = state.cliente.lock() {
                match cliente.enviar_prompt_llm(&state.prompt_llm, &state.coords_llm) {
                    Ok(_) => println!("[INFO] Prompt enviado correctamente"),
                    Err(e) => eprintln!("[ERROR] {e}"),
                }
            }
        }

        if response.changed() {
            procesar_edicion(state);
        }
    });
}

/// Actualiza el buffer local si el contenido remoto en ClienteRedis cambió.
fn sincronizar_buffer(ctx: &Context, state: &mut AppState) {
    // Solo continuar sincronizando si el documento sigue activo:
    if !state.documento_activo {
        return;
    }

    ctx.request_repaint_after(std::time::Duration::from_millis(100));

    if let Ok(cliente) = state.cliente.lock() {
        let contenido_actual = cliente.obtener_contenido_documento();

        if contenido_actual != state.buffer_edicion {
            state.buffer_edicion = contenido_actual;
            ctx.request_repaint();
        }
    }
}

/// Calcula diferencia local, actualiza en ClienteRedis y publica EDIT.
fn procesar_edicion(state: &mut AppState) {
    if !state.documento_activo {
        return; // Evita procesar ediciones si ya se está cerrando el documento
    }

    if let Ok(mut cliente) = state.cliente.lock() {
        let id_usuario = cliente.id.clone();
        let contenido_actual = cliente.obtener_contenido_documento();

        if let Some((inicio, fin, nuevo_texto)) =
            calcular_diferencia(&contenido_actual, &state.buffer_edicion)
        {
            // Actualiza el contenido parcial en el documento actual
            if let Err(e) = cliente.actualizar_contenido_parcial(inicio, fin, &nuevo_texto) {
                eprintln!("[ERROR] Falló actualizar contenido parcial: {e}");
            }

            // Publica el mensaje EDIT en el canal del documento
            let log_arc = Arc::clone(&cliente.log_consola);
            let mensaje = format!("EDIT|{inicio}:{fin}|{nuevo_texto}|{id_usuario}");
            let canal = state.nombre_documento.to_string();
            let _ = cliente.publicar_mensaje(&log_arc, &canal, &mensaje);
        }
    }
}

/// Sale del documento, limpia recursos y vuelve a la vista anterior.
fn salir_del_documento(state: &mut AppState) {
    state.documento_activo = false; // Detiene sincronización inmediatamente

    if let Ok(mut cliente) = state.cliente.lock() {
        cliente.cerrar_documento();
    }

    state.vista_actual = Vista::Editor;
}

/// Calcula el primer y último índice donde difieren `original` y `editado`,
/// devolviendo el rango a reemplazar y el texto nuevo.
fn calcular_diferencia(original: &str, editado: &str) -> Option<(usize, usize, String)> {
    let start = original
        .chars()
        .zip(editado.chars())
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| std::cmp::min(original.len(), editado.len()));

    let mut end_original = original.len();
    let mut end_editado = editado.len();

    while end_original > start
        && end_editado > start
        && original.chars().nth(end_original - 1) == editado.chars().nth(end_editado - 1)
    {
        end_original -= 1;
        end_editado -= 1;
    }

    let nuevo = editado
        .chars()
        .skip(start)
        .take(end_editado - start)
        .collect::<String>();

    Some((start, end_original, nuevo))
}
