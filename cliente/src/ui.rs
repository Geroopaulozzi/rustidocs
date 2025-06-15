use eframe::egui;
use crate::app::{RedisApp, Vista};
use common::element::Element;


pub fn render_ui(app: &mut RedisApp, ctx: &egui::Context, _frame: &mut eframe::Frame) {
    egui::CentralPanel::default().show(ctx, |ui| match app.vista {
        Vista::Selector => {
            ui.heading("Cliente Redis - Selección de Documento");

            if !app.conectado {
                ui.label("Conectar al servidor disponible:");
                if ui.button("🔌 Conectar a 127.0.0.1:6379").clicked() {
                    app.conectar();
                }

                if let Some(error) = &app.mensaje_error {
                    ui.colored_label(egui::Color32::RED, error);
                }
                return;
            }

            ui.horizontal(|ui| {
                ui.label("Nombre del nuevo documento:");
                ui.text_edit_singleline(&mut app.campo_doc);

                if ui.button("📄 Crear").clicked() {
                    app.crear_documento();
                }
            });

            // Documentos existentes (esto requiere que los nodos los informen)
            ui.separator();
            ui.label("Documentos disponibles (por ahora vacíos):");

            // Más adelante, podrías llenar esto con un comando LIST

            if let Some(error) = &app.mensaje_error {
                ui.colored_label(egui::Color32::RED, error);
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
