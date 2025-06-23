use common::cliente_redis::ClienteRedis;

/// Representa la vista actual de la aplicación
#[derive(Clone, PartialEq)]
pub enum Vista {
    Conexion,
    Modo,
    Consola,
    Editor,
    CrearDoc,
    EditorTxt,
    Login,
}

/// Estado global de la aplicación
pub struct AppState {
    pub vista_actual: Vista,
    pub cliente: ClienteRedis,
    pub nodo_conectado: Option<String>,
    pub input_consola: String,
    pub modo_pubsub_consola: bool,
    pub nombre_documento: String,
    pub buffer_edicion: String,
    pub username: String,
    pub password: String,
    pub login_error: Option<String>,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            vista_actual: Vista::Login,
            cliente: ClienteRedis::nuevo(),
            nodo_conectado: None,
            input_consola: String::new(),
            modo_pubsub_consola: false,
            nombre_documento: String::new(),
            buffer_edicion: String::new(),
            username: String::new(),
            password: String::new(),
            login_error: None,
        }
    }
}
