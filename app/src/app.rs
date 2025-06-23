use crate::state::{AppState, Vista};
use crate::vistas;
use common::nodo_utils::cargar_nodos_master;
use eframe::egui;

pub struct AppUI {
    pub state: AppState,
}

impl Default for AppUI {
    fn default() -> Self {
        let mut state = AppState::default();

        // Conectarse automáticamente al primer nodo master
        if let Some((id, direccion)) = cargar_nodos_master().into_iter().next() {
            if let Ok(mut cliente) = state.cliente.lock() {
                if cliente.conectar_a_nodo(&direccion) {
                    println!(
                        "[INFO] Conectado automáticamente a nodo master: {}",
                        direccion
                    );
                    state.nodo_conectado = Some(id);
                    state.vista_actual = Vista::Editor; // Arrancar directamente en el menú
                } else {
                    println!("[ERROR]  Falló la conexión a {}", direccion);
                }
            }
        } else {
            println!("[WARN] ⚠ No se encontró ningún nodo master disponible");
        }

        AppUI { state }
    }
}
impl eframe::App for AppUI {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        match self.state.vista_actual {
            // Vista::Conexion => vistas::eleccion_nodo::mostrar(ctx, &mut self.state),
            // Vista::Modo => vistas::modo::mostrar(ctx, &mut self.state),
            // Vista::Consola => vistas::consola::mostrar(ctx, &mut self.state),
            Vista::Editor => vistas::editor::mostrar(ctx, &mut self.state),
            Vista::CrearDoc => vistas::crear_doc::vista_crear_documento(ctx, &mut self.state),
            Vista::EditorTxt => vistas::editor_txt::mostrar(ctx, &mut self.state),
            Vista::AbrirDoc => vistas::abrir_doc::mostrar(ctx, &mut self.state),
            Vista::EditorPlanilla => vistas::editor_planilla::mostrar(ctx, &mut self.state),
        }
    }
}
