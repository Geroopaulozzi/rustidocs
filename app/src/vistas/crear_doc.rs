use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::element::Element;
use common::parser::{element_to_string_comando, parse_input_to_element};
use eframe::egui::{self, Context};

pub fn vista_crear_documento(ctx: &Context, state: &mut AppState) {

    egui::CentralPanel::default().show(ctx, |ui| {
        ui.vertical_centered(|ui| {
            ui.heading("📝 Crear nuevo documento de texto");
            ui.add_space(10.0);

            // Campo de entrada para nombre
            ui.horizontal(|ui| {
                ui.label("Nombre del archivo:");
                ui.text_edit_singleline(&mut state.nombre_documento);
            });

            ui.add_space(10.0);

            // Botones
            if ui.button("📄 Crear y editar").clicked() {
                let nombre = state.nombre_documento.trim();
                if !nombre.is_empty() {
                    // SET en Redis
                    let comando = Element::List(vec![
                        Element::RedisString("SET".into()),
                        Element::RedisString(nombre.into()),
                        Element::RedisString("".into()), // archivo vacío al crear
                    ]);

                    if let Some(respuesta) = state.cliente.enviar_elemento(&comando) {
                        if matches!(respuesta, Element::RedisString(_)) {
                            // Suscribirse al canal
                            if let Some(direccion) = state.cliente.obtener_direccion_actual() {
                                let canal = nombre.to_string();
                                let log_consola = state.cliente.log_consola.clone();

                                state
                                    .cliente
                                    .suscribirse_a_canal(&direccion, &canal, move |msg| {
                                        if let Ok(mut log) = log_consola.lock() {
                                            log.push(format!("📨 {}", msg));
                                        }
                                        // En el futuro: procesar EDIT/STATE
                                    });

                                // Avisar a microservicio con JOIN
                                let join_msg = format!("JOIN:{}", canal);
                                let _ = state.cliente.publicar_mensaje(&canal, &join_msg);

                                // Inicializar buffer de edición vacío (por ahora)
                                state.buffer_edicion = "".to_string();

                                // Cambiar a vista de edición
                                state.vista_actual = Vista::EditorTxt;
                            } else {
                                state.cliente.log("❌ No hay nodo conectado.");
                            }
                        } else {
                            state.cliente.log("❌ Error al crear el documento.");
                        }
                    }
                } else {
                    state
                        .cliente
                        .log("❗ Nombre de archivo no puede estar vacío.");
                }
            }

            boton_volver_al_menu(ui, state);
        });
    });
}
