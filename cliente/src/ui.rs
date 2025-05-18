//! Interfaz gráfica del cliente Redis usando `egui` y `eframe`.
//!
//! Este módulo define el layout de la interfaz, conexión al servidor y la interacción del usuario
//! con el cliente (entrada de comandos, log, y canales Pub/Sub).

use eframe::{Frame, egui};
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

use common::serializer::serialize_element;

use crate::app::RedisApp;
use crate::utils;

/// Renderiza la interfaz principal del cliente.
///
/// - Permite conectarse a un servidor Redis TCP.
/// - Envía comandos escritos manualmente.
/// - Muestra logs globales y mensajes Pub/Sub por canal.
///
/// # Argumentos
/// * `app` - Estado compartido del cliente.
/// * `ctx` - Contexto de `egui`.
/// * `_frame` - Frame actual (no se utiliza).
pub fn render_ui(app: &mut RedisApp, ctx: &egui::Context, _frame: &mut Frame) {
    egui::CentralPanel::default().show(ctx, |ui| {
        ui.heading("Cliente Redis");

        // Conexión
        if !app.connected {
            ui.horizontal(|ui| {
                ui.label("Host:");
                ui.text_edit_singleline(&mut app.address);
                ui.label("Puerto:");
                ui.text_edit_singleline(&mut app.port);
                if ui.button("Conectar").clicked() {
                    let endpoint = format!("{}:{}", app.address, app.port);
                    match TcpStream::connect(&endpoint) {
                        Ok(stream) => {
                            stream.set_nonblocking(true).unwrap();
                            app.stream = Some(Arc::new(Mutex::new(stream)));
                            app.global_log
                                .lock()
                                .unwrap()
                                .push_str(&format!("[INFO] Conectado a {}\n", endpoint));
                        }
                        Err(e) => {
                            app.global_log
                                .lock()
                                .unwrap()
                                .push_str(&format!("[ERROR] {}\n", e));
                        }
                    }
                }
            });
        } else {
            ui.label(format!("Conectado a {}:{}", app.address, app.port));
        }

        ui.separator();

        // Entrada de comando manual
        ui.horizontal(|ui| {
            ui.label("Comando:");
            ui.text_edit_singleline(&mut app.input);
            if ui.button("Enviar").clicked() {
                if let Some(stream_arc) = &app.stream {
                    let elem = utils::parse_input_to_element(&app.input);
                    let msg = serialize_element(&elem);
                    let _ = stream_arc.lock().unwrap().write_all(msg.as_bytes());
                    app.input.clear();
                }
            }
        });

        ui.separator();

        // Log global colapsable
        egui::CollapsingHeader::new("Log global")
            .default_open(false)
            .show(ui, |ui| {
                egui::ScrollArea::vertical()
                    .max_height(150.0)
                    .show(ui, |ui| {
                        let log = app.global_log.lock().unwrap();
                        ui.label(log.as_str());
                    });
            });

        ui.separator();

        // Canales Pub/Sub
        let chans = app.channels.lock().unwrap();
        for (chan, msgs) in chans.iter() {
            egui::CollapsingHeader::new(format!("Canal: {}", chan))
                .default_open(true)
                .show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .max_height(200.0)
                        .show(ui, |ui| {
                            for m in msgs {
                                ui.label(m);
                            }
                        });
                });
        }
    });
}
