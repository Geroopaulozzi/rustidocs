use crate::state::{AppState, Vista};
use eframe::egui::{self, Context, TextEdit};

/// Vista de edición de documentos de texto colaborativos.
/// Sincroniza automáticamente con el contenido en memoria gestionado por ClienteRedis.
/// Al detectar un cambio en el documento remoto, actualiza el buffer local.
/// Al editar localmente, calcula la diferencia y publica la edición por Pub/Sub.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    sincronizar_buffer(ctx, state);

    egui::CentralPanel::default().show(ctx, |ui| {
        ui.heading(format!("✏ Editando documento: {}", state.nombre_documento));

        if ui.button("⬅ Salir del documento").clicked() {
            salir_del_documento(state);
            return;
        }

        ui.separator();
        ui.label("Contenido:");

        let editor = TextEdit::multiline(&mut state.buffer_edicion)
            .desired_rows(20)
            .lock_focus(true)
            .frame(true)
            .id_source(format!("editor-{}", state.nombre_documento));

        let response = ui.add(editor);

        if response.changed() {
            procesar_edicion(state);
        }
    });
}

/// Actualiza el buffer local si el contenido remoto en ClienteRedis cambió.
fn sincronizar_buffer(ctx: &Context, state: &mut AppState) {
    ctx.request_repaint_after(std::time::Duration::from_millis(100));

    if let Ok(cliente) = state.cliente.lock() {
        let contenido_actual = cliente.obtener_contenido_documento(&state.nombre_documento);
        if contenido_actual != state.buffer_edicion {
            println!(
                "[DEBUG] 🔄 Buffer actualizado desde cliente: '{}'",
                contenido_actual
            );
            state.buffer_edicion = contenido_actual;
            ctx.request_repaint();
        }
    }
}

/// Calcula diferencia local, actualiza en ClienteRedis y publica EDIT.
fn procesar_edicion(state: &mut AppState) {
    if let Ok(mut cliente) = state.cliente.lock() {
        let id_usuario = cliente.id.clone();
        let contenido_actual = cliente.obtener_contenido_documento(&state.nombre_documento);

        if let Some((inicio, fin, nuevo_texto)) =
            calcular_diferencia(&contenido_actual, &state.buffer_edicion)
        {
            println!(
                "[DEBUG] 📝 Edit detectado: reemplazar {}..{} por '{}'",
                inicio, fin, nuevo_texto
            );

            cliente.actualizar_contenido_parcial(
                &state.nombre_documento,
                inicio,
                fin,
                &nuevo_texto,
            );

            let mensaje = format!("EDIT|{}:{}|{}|{}", inicio, fin, nuevo_texto, id_usuario);
            let _ = cliente.publicar_mensaje(&state.nombre_documento, &mensaje);
        }
    }
}

/// Sale del documento, limpia recursos y vuelve a la vista anterior.
fn salir_del_documento(state: &mut AppState) {
    if let Ok(mut cliente) = state.cliente.lock() {
        cliente.cerrar_documento(&state.nombre_documento);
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
