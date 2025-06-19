use eframe::egui;
use crate::app::{RedisApp, Vista};
use common::element::Element;


pub fn render_ui(app: &mut RedisApp, ctx: &egui::Context, _frame: &mut eframe::Frame) {
    egui::CentralPanel::default().show(ctx, |ui| match app.vista {
        Vista::Selector => {
            ui.heading("Cliente Redis");
            if !app.conectado {
                // Paso 1: mostrar solo botón de conexión
                ui.label("Conectarse al servidor:");
                if ui.button("🔌 Conectar a 127.0.0.1:7000").clicked() {
                    app.conectar();
                }

                if let Some(error) = &app.mensaje_error {
                    ui.colored_label(egui::Color32::RED, error);
                }

            } else {
                // Paso 2: opciones luego de estar conectado
                ui.label("Conectado como:");
                ui.monospace(&app.usuario);
                ui.separator();

                if ui.button("📄 Crear o abrir documento").clicked() {
                    // Mostramos campo para crear documento
                    // Esto puede ir directo a Vista::Editor o mostrar un submenú
                    app.vista = Vista::Editor;
                }

                if ui.button("🖥️ Abrir Consola de Comandos").clicked() {
                    app.vista = Vista::Consola;
                }

                if let Some(error) = &app.mensaje_error {
                    ui.colored_label(egui::Color32::RED, error);
                }
            }
        }

        Vista::Editor => {
            ui.heading("Editor de Documento");

            ui.horizontal(|ui| {
                ui.label("Usuario:");
                ui.monospace(&app.usuario);
                ui.label("Documento:");
                if let Some(canal) = &app.canal_actual {
                    ui.monospace(canal);
                }
            });

            ui.separator();
            let contenido = app.obtener_contenido_actual();
            let mut nuevo_contenido = contenido.clone();

            if ui.text_edit_multiline(&mut nuevo_contenido).changed() {
                let (inicio, fin) = diferencia_indices(&contenido, &nuevo_contenido);
                let reemplazo = &nuevo_contenido[inicio..fin];
                app.enviar_edicion(inicio, fin, reemplazo);
            }

            ui.separator();
            ui.label("Usuarios conectados:");
            for u in app.obtener_usuarios() {
                ui.monospace(format!("{} ", u));
            }
        }

        Vista::Consola => {
            ui.heading("Consola de Comandos Redis");

            ui.horizontal(|ui| {
                ui.label("Comando:");
                ui.text_edit_singleline(&mut app.comando_actual);
                if ui.button("Enviar").clicked() {
                    app.procesar_comando();
                }
            });

            ui.separator();
            egui::ScrollArea::vertical().max_height(300.0).show(ui, |ui| {
                for r in &app.respuestas_consola {
                    ui.label(r);
                }
            });

            ui.separator();
            if ui.button("Volver al selector").clicked() {
                app.vista = Vista::Selector;
            }

            ui.separator();
            if let Ok(log) = app.cliente.log_consola.lock() {
                if !log.is_empty() {
                    ui.label("Log del servidor (Pub/Sub):");
                    egui::ScrollArea::vertical().max_height(300.0).show(ui, |ui| {
                        if let Ok(log) = app.cliente.log_consola.lock() {
                            for linea in log.iter() {
                                ui.label(linea);
                            }
                        }
                    });
                    ui.separator();
                    if ui.button("🧹 Limpiar log").clicked() {
                        drop(log); // soltar antes de relock
                        if let Ok(mut log) = app.cliente.log_consola.lock() {
                            log.clear();
                        }
                    }
                }
            }
        }
    });
}

fn diferencia_indices(a: &str, b: &str) -> (usize, usize) {
    let start = a.chars()
        .zip(b.chars())
        .position(|(ac, bc)| ac != bc)
        .unwrap_or_else(|| a.len().min(b.len()));
    let end = b.len().max(a.len());
    (start, end)
}
