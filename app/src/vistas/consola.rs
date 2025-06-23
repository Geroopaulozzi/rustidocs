use crate::components::header_nodo::mostrar_encabezado;
use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::AppState;
use common::cliente_redis::ClienteRedis;
use common::element::Element;
use common::interprete::Interpretable;
use common::parser::parse_input_to_element;
use eframe::egui::{self, Context};
use std::sync::Arc;

#[allow(dead_code)]
pub fn mostrar(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        // Procesar mensajes recibidos por mpsc
        if let Some(rx) = &state.rx_mensajes {
            while let Ok((canal, mensaje)) = rx.try_recv() {
                if let Ok(mut cliente) = state.cliente.lock() {
                    cliente.interpretar_mensaje(&canal, &mensaje);
                    if let Ok(mut log) = cliente.log_consola.lock() {
                        log.push(format!("📨 {}", mensaje));
                    }
                }
            }
        }

        mostrar_encabezado(ui, state);
        ui.heading("Consola de comandos Redis Cluster");

        boton_volver_al_menu(ui, state);

        ui.horizontal(|ui| {
            ui.label("Comando:");
            ui.text_edit_singleline(&mut state.input_consola);

            if ui.button("Enviar").clicked() {
                let input = state.input_consola.trim().to_string();
                if input.is_empty() {
                    return;
                }

                // Lock del cliente
                if let Ok(mut cliente) = state.cliente.lock() {
                    let elem = parse_input_to_element(&input);

                    let comando = match &elem {
                        Element::List(elems) if !elems.is_empty() => {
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
                                        if let Some(direccion) = cliente.obtener_direccion_actual()
                                        {
                                            let _cliente_arc = Arc::clone(&state.cliente);
                                            let (tx, rx) = std::sync::mpsc::channel();
                                            if ClienteRedis::suscribirse_a_canal(
                                                &direccion, canal, tx,
                                            ) {
                                                state.rx_mensajes = Some(rx);
                                            }
                                        } else {
                                            cliente.log("No hay nodo conectado para suscribirse.");
                                        }
                                    }
                                }
                            }
                        }

                        "PUBLISH" | "UNSUBSCRIBE" => {
                            let _ = cliente.enviar_elemento(&elem);

                            if comando == "UNSUBSCRIBE" {
                                state.modo_pubsub_consola = true;
                                if let Element::List(elems) = &elem {
                                    if elems.len() >= 2 {
                                        if let Element::RedisString(canal) = &elems[1] {
                                            cliente.limpiar_canal(canal);
                                        }
                                    }
                                }
                            }
                        }

                        _ => {
                            let _ = cliente.enviar_elemento(&elem);
                        }
                    }

                    state.input_consola.clear();
                }
            }
        });

        ui.separator();
        ui.label("Historial:");

        if let Ok(cliente) = state.cliente.lock() {
            if let Ok(log) = cliente.log_consola.lock() {
                for linea in log.iter().rev().take(20) {
                    ui.monospace(linea);
                }
            } else {
                ui.colored_label(egui::Color32::RED, "Error al acceder al historial.");
            }
        } else {
            ui.colored_label(egui::Color32::RED, "Error al acceder al cliente.");
        }
    });
}
