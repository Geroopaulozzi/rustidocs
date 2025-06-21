use crate::components::header_nodo::mostrar_encabezado;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::AppState;
use common::element::Element;
use common::parser::parse_input_to_element;
use eframe::egui::{self, Context};
use std::sync::Arc;

pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        mostrar_encabezado(ui, state);
        ui.heading("Consola de comandos Redis Cluster");

        boton_volver_al_menu(ui, state);

        // Campo de entrada para comandos (habilitado incluso en modo Pub/Sub)
        ui.horizontal(|ui| {
            ui.label("Comando:");
            ui.text_edit_singleline(&mut state.input_consola);

            if ui.button("Enviar").clicked() {
                let input = state.input_consola.trim();
                if !input.is_empty() && state.cliente.nodo_actual.is_some() {
                    let elem = parse_input_to_element(input);
                    let comando = match &elem {
                        Element::List(elems) if elems.len() >= 1 => {
                            if let Element::RedisString(cmd) = &elems[0] {
                                cmd.to_uppercase()
                            } else {
                                "".into()
                            }
                        }
                        _ => "".into(),
                    };

                    match comando.as_str() {
                        "SUBSCRIBE" => {
                            state.modo_pubsub_consola = true;
                            if let Element::List(elems) = &elem {
                                if elems.len() >= 2 {
                                    if let Element::RedisString(canal) = &elems[1] {
                                        if let Some(direccion) =
                                            state.cliente.obtener_direccion_actual()
                                        {
                                            let canal = canal.clone();
                                            let log_consola: std::sync::Arc<
                                                std::sync::Mutex<Vec<String>>,
                                            > = Arc::clone(&state.cliente.log_consola);

                                            state.cliente.suscribirse_a_canal(
                                                &direccion,
                                                &canal,
                                                move |msg| {
                                                    if let Ok(mut log) = log_consola.lock() {
                                                        log.push(format!("📨 {}", msg));
                                                    }
                                                },
                                            );
                                        } else {
                                            if let Ok(mut log) = state.cliente.log_consola.lock() {
                                                log.push(
                                                    "❌ No hay nodo conectado para suscribirse."
                                                        .into(),
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        "PUBLISH" => {
                            state.cliente.enviar_elemento(&elem);
                        }
                        "UNSUBSCRIBE" => {
                            state.modo_pubsub_consola = true;
                            state.cliente.enviar_elemento(&elem);

                            if let Element::List(elems) = &elem {
                                if elems.len() >= 2 {
                                    if let Element::RedisString(canal) = &elems[1] {
                                        state.cliente.limpiar_canal(&canal);
                                    }
                                }
                            }
                        }
                        _ => {
                            // Otros comandos permitidos incluso en modo Pub/Sub
                            state.cliente.enviar_elemento(&elem);
                        }
                    }

                    state.input_consola.clear();
                }
            }
        });

        // Mostrar log de consola
        ui.separator();
        ui.label("Historial:");
        if let Ok(log) = state.cliente.log_consola.lock() {
            for linea in log.iter().rev().take(20) {
                ui.monospace(linea);
            }
        } else {
            ui.colored_label(egui::Color32::RED, "Error al acceder al historial.");
        }
    });
}
