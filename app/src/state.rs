use common::cliente_redis::ClienteRedis;
use std::sync::{Arc, Mutex};

/// Representa la vista actual de la aplicación
#[derive(Clone, PartialEq)]
pub enum Vista {
    // Conexion,
    // Modo,
    // Consola,
    Editor,
    CrearDoc,
    EditorTxt,
    AbrirDoc,
    EditorPlanilla,
}

/// Estado global de la aplicación
pub struct AppState {
    pub vista_actual: Vista,
    pub cliente: Arc<Mutex<ClienteRedis>>,
    pub nodo_conectado: Option<String>,
    pub input_consola: String,
    pub modo_pubsub_consola: bool,
    pub nombre_documento: String,
    pub buffer_edicion: String,
    pub rx_mensajes: Option<std::sync::mpsc::Receiver<(String, String)>>,
    pub buffer_desactualizado: bool, // <- nuevo campo para forzar actualización del buffer en vista
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            vista_actual: Vista::Editor,
            cliente: Arc::new(Mutex::new(ClienteRedis::nuevo())),
            nodo_conectado: None,
            input_consola: String::new(),
            modo_pubsub_consola: false,
            nombre_documento: String::new(),
            buffer_edicion: String::new(),
            rx_mensajes: None,
            buffer_desactualizado: true, // <- se fuerza una sincronización al abrir
        }
    }
}
