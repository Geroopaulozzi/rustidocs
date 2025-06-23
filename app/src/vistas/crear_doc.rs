use crate::components::volver_al_menu::boton_volver_al_menu;
use crate::state::{AppState, Vista};
use common::{cliente_redis::ClienteRedis, element::Element};
use eframe::egui::{self, Context};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
/// Muestra la vista para crear un nuevo documento de texto o abrir el editor de planillas.
///
/// Esta pantalla permite al usuario ingresar un nombre para un nuevo documento de texto,
/// crearlo en el Redis Cluster (comando `SET`), suscribirse al canal correspondiente,
/// y notificar al microservicio mediante mensajes `NUEVO|...` y `JOIN|...`.
///
/// También ofrece un botón para saltar directamente al editor de planillas, sin necesidad de crear un documento.
pub fn vista_crear_documento(ctx: &Context, state: &mut AppState) {
    egui::CentralPanel::default().show(ctx, |ui| {
        ui.vertical_centered(|ui| {
            ui.heading("📝 Crear nuevo documento de texto");
            ui.add_space(10.0);

            ui.horizontal(|ui| {
                ui.label("Nombre del archivo:");
                ui.text_edit_singleline(&mut state.nombre_documento);
            });

            ui.add_space(10.0);

            if ui.button("📄 Crear y editar").clicked() {
                let nombre = state.nombre_documento.trim().to_string();
                if !nombre.is_empty() {
                    let comando = Element::List(vec![
                        Element::RedisString("SET".into()),
                        Element::RedisString(nombre.clone()),
                        Element::RedisString("".into()),
                    ]);

                    if let Ok(mut cliente) = state.cliente.lock() {
                        if let Some(respuesta) = cliente.enviar_elemento(&comando) {
                            if matches!(respuesta, Element::RedisString(_)) {
                                if let Some(direccion) = cliente.obtener_direccion_actual() {
                                    let (tx, rx) = mpsc::channel(); // canal nuevo
                                    if ClienteRedis::suscribirse_a_canal(&direccion, &nombre, tx) {
                                        cliente.suscribirse_a_documento(&nombre);
                                        state.rx_mensajes = Some(rx); // guardamos receiver

                                        let nuevo_msg = format!("NUEVO|{}", nombre);
                                        let _ =
                                            cliente.publicar_mensaje("canal_control", &nuevo_msg);

                                        // TEMPORAL - esperar a que el microservicio se suscriba
                                        thread::sleep(Duration::from_millis(100));
                                        // Publicamos JOIN
                                        let join_msg = format!("JOIN|{}", cliente.id);
                                        let _ = cliente.publicar_mensaje(&nombre, &join_msg);

                                        drop(cliente);
                                        state.buffer_edicion.clear();
                                        state.vista_actual = Vista::EditorTxt;
                                    } else {
                                        cliente.log("Falló la suscripción al canal.");
                                    }
                                } else {
                                    cliente.log("No hay nodo conectado.");
                                }
                            } else {
                                cliente.log("Error al crear el documento.");
                            }
                        }
                    }
                } else if let Ok(cliente) = state.cliente.lock() {
                    cliente.log("Nombre de archivo no puede estar vacío.");
                }
            }

            ui.add_space(10.0);

            if ui.button("📊 Crear y editar planilla").clicked() {
                state.vista_actual = Vista::EditorPlanilla;
            }

            boton_volver_al_menu(ui, state);
        });
    });
}
