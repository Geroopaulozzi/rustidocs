use crate::state::{AppState, Vista};
use crate::vistas;
use eframe::egui;

#[derive(Default)]
pub struct AppUI {
    pub state: AppState,
}

impl eframe::App for AppUI {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        match self.state.vista_actual {
            Vista::Conexion => vistas::eleccion_nodo::mostrar(ctx, &mut self.state),
            Vista::Modo => vistas::modo::mostrar(ctx, &mut self.state),
            Vista::Consola => vistas::consola::mostrar(ctx, &mut self.state),
            Vista::Editor => vistas::editor::mostrar(ctx, &mut self.state),
            Vista::CrearDoc => vistas::crear_doc::vista_crear_documento(ctx, &mut self.state),
            Vista::EditorTxt => vistas::editor_txt::mostrar(ctx, &mut self.state),
            Vista::Login => {vistas::login::mostrar_login(ctx, &mut self.state)},
        }
    }
}
