use common::cliente_redis::ClienteRedis;

/// Representa la vista actual de la aplicación
#[derive(Clone, PartialEq)]
pub enum Vista {
    Conexion, // Elegir nodo
    Modo,     // Elegir consola o editor
    Consola,  // Modo consola Redis
    Editor,   // Modo editor colaborativo
}

/// Estado global de la aplicación
pub struct AppState {
    pub vista_actual: Vista,
    pub cliente: ClienteRedis,
    pub nodo_conectado: Option<String>,
    pub input_consola: String, // ← nuevo campo
    pub modo_pubsub_consola: bool,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            vista_actual: Vista::Conexion,
            cliente: ClienteRedis::nuevo(),
            nodo_conectado: None,
            input_consola: String::new(),
            modo_pubsub_consola: false,
        }
    }
}