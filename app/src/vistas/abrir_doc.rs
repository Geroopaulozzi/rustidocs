// use crate::components::header_nodo::mostrar_encabezado;
use crate::components::mensajes::mostrar_mensaje_error;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::element::Element;
use egui::Context;

/// Muestra la vista para abrir un documento de texto o acceder al editor de planillas.
///
/// Esta interfaz permite al usuario ingresar el nombre de un documento existente, intentar abrirlo
/// y suscribirse al canal correspondiente para colaboración en tiempo real. También brinda un acceso
/// directo al editor de planillas.
///
/// # Comportamiento
/// - Valida que el nombre del documento no esté vacío.
/// - Intenta obtener el contenido usando el cliente Redis (`GET`).
/// - Si el documento es texto plano (`RedisString`), lo carga y cambia a `Vista::EditorTxt`.
/// - En caso de error o contenido inválido, muestra un mensaje.
/// - Proporciona un botón adicional para acceder directamente a `Vista::EditorPlanilla`.
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        // mostrar_encabezado(ui, state);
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

            // Intentar abrir el documento usando el cliente
            let cliente_lock = state.cliente.lock();
            if let Ok(mut cliente) = cliente_lock {
                match cliente.abrir_documento(nombre) {
                    Ok(Some(contenido)) => {
                        println!("[INFO] Documento '{}' cargado correctamente.", nombre);

                        if let Some(direccion) = cliente.obtener_direccion_actual() {
                            let (tx, rx) = std::sync::mpsc::channel();
                            if common::cliente_redis::ClienteRedis::suscribirse_a_canal(
                                &direccion, nombre, tx,
                            ) {
                                state.rx_mensajes = Some(rx);
                                // println!("[DEBUG] ✅ Suscripto a canal '{}'", nombre);
                            } else {
                                cliente.log("❌ Falló la suscripción al canal al abrir documento.");
                            }
                        } else {
                            cliente.log("❌ No se pudo obtener la dirección del nodo.");
                        }

                        // Guardar en el buffer local y cambiar de vista
                        state.buffer_edicion = match contenido {
                            Element::RedisString(s) => s,
                            _ => {
                                mostrar_mensaje_error(
                                    ui,
                                    "El contenido del documento no es texto.",
                                );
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
            } else {
                mostrar_mensaje_error(ui, "No se pudo acceder al cliente.");
            }
        }

        ui.add_space(10.0);

        if ui.button("📊 Abrir planilla").clicked() {
            state.vista_actual = Vista::EditorPlanilla;
        }
    });
}
