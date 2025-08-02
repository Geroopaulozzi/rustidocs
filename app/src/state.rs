//! Define el estado global de la aplicación RustiDocs.
//!
//! Este módulo contiene la estructura `AppState`, que almacena toda la información
//! compartida entre vistas, como el cliente Redis, el documento en edición, y el
//! receptor de mensajes para sincronización colaborativa.
//!
//! También incluye el enum `Vista`, que representa la pantalla actual que se muestra
//! en la interfaz de usuario.
use common::cliente_redis::ClienteRedis;
use common::documento::TipoDocumento;
use common::nodo_utils::cargar_nodos_master;
use std::sync::{Arc, Mutex};
use rand::seq::SliceRandom;
use rand::thread_rng;

/// Representa la vista actual de la aplicación.
///
/// Las vistas determinan qué componente visual se muestra en pantalla.
#[derive(Clone, PartialEq)]
pub enum Vista {
    Editor,         // Menú principal
    CrearDoc,       // Vista para crear un nuevo documento de texto
    EditorTxt,      // Editor de texto colaborativo
    AbrirDoc,       // Vista para abrir documentos existentes
    EditorPlanilla, // Editor de planillas (matriz 2D)
    Login,
}

/// Estado global compartido entre vistas de la aplicación.
///
/// Esta estructura encapsula toda la información que debe persistir
/// y compartirse entre los distintos componentes visuales del sistema.
pub struct AppState {
    /// Vista actual mostrada en la UI.
    pub vista_actual: Vista,

    /// Cliente Redis que maneja las conexiones y edición colaborativa.
    pub cliente: Arc<Mutex<ClienteRedis>>,

    /// ID del nodo maestro al que se está conectado (si hay).
    pub nodo_conectado: Option<String>,

    /// Entrada de texto para la consola (modo texto directo).
    pub input_consola: String,

    /// Indica si la consola está en modo Pub/Sub.
    pub modo_pubsub_consola: bool,

    /// Nombre del documento que está siendo editado.
    pub nombre_documento: String,

    /// Último contenido enviado por procesar_edicion.
    /// Se usa para detectar si el texto del editor cambió desde el último envío.
    pub ultimo_buffer_enviado: String,

    /// Buffer local con el contenido del documento en edición.
    pub buffer_edicion: String,
    pub username: String,
    pub password: String,
    pub login_error: Option<String>,

    /// Indica si el buffer local necesita ser sincronizado con Redis.
    pub documento_activo: bool,
    pub tipo_documento_creacion: TipoDocumento,
    pub buffer_planilla: Vec<Vec<String>>,
    pub celda_activa: Option<(usize, usize)>,
    pub buffer_edicion_celda: Option<String>,

    pub prompt_llm: String,
    pub coords_llm: String,
}

impl Default for AppState {
    /// Inicializa un estado por defecto:
    /// - Vista inicial: `Editor`
    /// - Crea un nuevo cliente Redis.
    /// - Buffer y campos vacíos.
    fn default() -> Self {
        Self {
            vista_actual: Vista::Login,
            cliente: Arc::new(Mutex::new(ClienteRedis::nuevo())),
            nodo_conectado: None,
            input_consola: String::new(),
            modo_pubsub_consola: false,
            nombre_documento: String::new(),
            buffer_edicion: String::new(),
            username: String::new(),
            password: String::new(),
            login_error: None,
            documento_activo: false,
            tipo_documento_creacion: TipoDocumento::Texto,
            buffer_planilla: vec![vec![String::new(); 10]; 10],
            celda_activa: None,
            buffer_edicion_celda: None,
            prompt_llm: String::new(),
            coords_llm: String::new(),
            
            ultimo_buffer_enviado:String::new(),
        }
    }
}

impl AppState {
    pub fn conectar_automaticamente(&mut self) {
        // Cargar todos los nodos master
        let nodos: Vec<(String, String)> = cargar_nodos_master().into_iter().collect();

        if let Some((id, direccion)) = nodos.choose(&mut thread_rng()).cloned() {
            if let Ok(mut cliente) = self.cliente.lock() {
                match cliente.conectar_a_nodo(&direccion) {
                    Ok(_) => {
                        println!(
                            "[INFO] Conectado automáticamente a nodo master: {}",
                            direccion
                        );
                        self.nodo_conectado = Some(id);
                        self.vista_actual = Vista::Editor;
                    }
                    Err(error) => {
                        println!("[ERROR] {}", error);
                    }
                }
            } else {
                println!("[ERROR] could not lock node");
            }
        } else {
            println!("[WARN] No se encontró ningún nodo master disponible");
        }
    }
}
