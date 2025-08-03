use crate::state::{AppState, Vista};
use crate::vistas;

use eframe::egui;
/// Estructura principal de la aplicación gráfica de RustiDocs.
///
/// Esta estructura implementa el trait `eframe::App`, permitiendo manejar
/// el ciclo de vida de la aplicación y delegar el control a distintas vistas
/// según el estado actual (`AppState::vista_actual`).
#[derive(Default)]
pub struct AppUI {
    /// Estado global compartido entre las vistas.
    pub state: AppState,
}

/// Inicializa la aplicación con el estado por defecto y se conecta automáticamente
/// al primer nodo master disponible, si lo hay. Si la conexión es exitosa,
/// la vista inicial será `Vista::Editor`.
///
/// # Logs:
/// - Imprime mensajes informativos si logra conectarse a un nodo.
/// - Imprime advertencias si no hay nodos disponibles o falla la conexión.
impl eframe::App for AppUI {
    /// Función principal que se llama en cada frame del ciclo de vida de la GUI.
    ///
    /// Muestra la vista correspondiente según el estado actual (`vista_actual`) del `AppState`.
    /// Cada vista es responsable de renderizar su interfaz y modificar el estado global si es necesario.
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        match self.state.vista_actual {
            Vista::Editor => vistas::editor::mostrar(ctx, &mut self.state),
            Vista::CrearDoc => vistas::crear_doc::vista_crear_documento(ctx, &mut self.state),
            Vista::EditorTxt => vistas::editor_txt::mostrar(ctx, &mut self.state),
            Vista::AbrirDoc => vistas::abrir_doc::mostrar(ctx, &mut self.state),
            Vista::EditorPlanilla => vistas::editor_planilla::mostrar(ctx, &mut self.state),
            Vista::Login => vistas::login::mostrar_login(ctx, &mut self.state),
            Vista::ListarDocs => vistas::listar_documentos::vista_listar_documentos(ctx,&mut self.state),
        }
    }
}
