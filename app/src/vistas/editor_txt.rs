use crate::state::{AppState, Vista};
use common::interprete::Interpretable;
use eframe::egui::{self, Context, TextEdit};

/// Muestra la vista de edición de documentos de texto colaborativos.
///
/// Esta vista permite a un usuario visualizar y modificar el contenido de un documento
/// almacenado en Redis y sincronizado en tiempo real con otros usuarios mediante Pub/Sub.
///
/// # Funcionalidades:
/// - Sincroniza el contenido desde Redis si `buffer_desactualizado` es `true`.
/// - Escucha mensajes por canal (`STATE` y `EDIT`) y los interpreta.
/// - Detecta cambios locales en el contenido y publica un mensaje `EDIT|inicio:fin|texto|usuario`.
/// - Permite salir del documento y volver a `Vista::Editor`, limpiando suscripciones.
///
/// # Estructura:
/// - Encabezado con el nombre del documento.
/// - Botón para salir del documento.
/// - Área de texto editable con detección de diferencias.
/// - Lógica de sincronización y recepción de mensajes de otros usuarios.
///
/// # Interacción Pub/Sub:
/// - `STATE`: reemplaza el contenido y la lista de usuarios conectados.
/// - `EDIT`: aplica una edición parcial (rango) al contenido actual.
/// - La edición local también se envía como `EDIT` al canal correspondiente.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    if state.buffer_desactualizado {
        if let Ok(cliente) = state.cliente.lock() {
            let nuevo_contenido = cliente.obtener_contenido_documento(&state.nombre_documento);
            println!(
                "[DEBUG] 📥 Obtenido contenido desde Redis para '{}': '{}'",
                state.nombre_documento, nuevo_contenido
            );
            println!(
                "[DEBUG] 🔄 Estado actual del buffer antes de actualizar: '{}'",
                state.buffer_edicion
            );
            state.buffer_edicion = nuevo_contenido;
            state.buffer_desactualizado = false;
            ctx.request_repaint();
        }
    }

    egui::CentralPanel::default().show(ctx, |ui| {
        // mostrar_encabezado(ui, state);

        ui.heading(format!("✏ Editando documento: {}", state.nombre_documento));

    if ui.button("⬅ Salir del documento").clicked() {
        // Cortá el receiver para que el hilo de escucha salga (opcional, pero mejor)
        state.rx_mensajes = None;

        // Cerrá el stream_pubsub ANTES de desuscribirse para que el hilo termine solo
        if let Ok(mut cliente) = state.cliente.lock() {
            if let Some(nodo) = &cliente.nodo_actual {
                if let Ok(mut nodo_lock) = nodo.lock() {
                    nodo_lock.stream_pubsub = None; // esto cierra el socket y hace que el hilo de lectura salga
                }
            }

            // Ahora hacé la limpieza
            cliente.desuscribirse_de_canal(&state.nombre_documento);
        }

        state.vista_actual = Vista::Editor;
        return;
    }


        ui.separator();
        ui.label("Contenido:");

        if let Some(rx) = &state.rx_mensajes {
            while let Ok((canal, mensaje)) = rx.try_recv() {
                println!("[DEBUG] Mensaje recibido de canal '{}': {}", canal, mensaje);
                if let Ok(mut cliente) = state.cliente.lock() {
                    if mensaje.starts_with("STATE|") || mensaje.starts_with("EDIT|") {
                        println!(
                            "[DEBUG vista] 🔁 Mensaje de sincronización recibido: {:?}",
                            mensaje
                        );
                        state.buffer_desactualizado = true;
                    }
                    cliente.interpretar_mensaje(&canal, &mensaje);
                }
            }
        }

        let editor = TextEdit::multiline(&mut state.buffer_edicion)
            .desired_rows(20)
            .lock_focus(true)
            .frame(true)
            .id_source(format!("editor-{}", state.nombre_documento));

        let response = ui.add(editor);

        if response.changed() {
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
                        &state.nombre_documento.clone(),
                        inicio,
                        fin,
                        &nuevo_texto,
                    );

                    let mensaje = format!("EDIT|{}:{}|{}|{}", inicio, fin, nuevo_texto, id_usuario);
                    let _ = cliente.publicar_mensaje(&state.nombre_documento, &mensaje);
                }
            }
        }
    });
}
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
