//! Punto de entrada de la aplicación cliente Redis con interfaz gráfica usando `eframe`.
//!
//! Este cliente permite conectarse a un servidor Redis personalizado, enviar comandos
//! y visualizar respuestas de forma interactiva.

mod app;
mod network;
mod ui;
mod utils;

use app::RedisApp;
use eframe::egui;
use eframe::App;

struct AppWrapper {
    inner: RedisApp,
}

impl App for AppWrapper {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        ui::render_ui(&mut self.inner, ctx, frame);
    }
}

fn main() -> Result<(), eframe::Error> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([600.0, 500.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Cliente Redis",
        options,
        Box::new(|_cc| Box::new(AppWrapper {
            inner: RedisApp::new(),
        })),
    )
}

