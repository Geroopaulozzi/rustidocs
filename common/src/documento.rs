use crate::element::Element;
use std::collections::HashSet;
use std::time::SystemTime;

/// Representa un documento colaborativo (texto o planilla) gestionado por el cliente.
#[derive(Clone)]
pub struct Documento {
    /// Nombre del documento (canal asociado).
    pub nombre: String,

    /// Contenido del documento (texto o lista anidada).
    pub contenido: Element,

    /// Conjunto de usuarios conectados al documento.
    pub usuarios: HashSet<String>,

    /// Timestamp de la última modificación.
    pub ultima_actualizacion: SystemTime,
}

impl Documento {
    /// Crea un nuevo documento vacío.
    pub fn nuevo(nombre: &str) -> Self {
        Self {
            nombre: nombre.to_string(),
            contenido: Element::RedisString(String::new()),
            usuarios: HashSet::new(),
            ultima_actualizacion: SystemTime::UNIX_EPOCH,
        }
    }

    /// Actualiza el contenido completo del documento.
    pub fn actualizar_contenido(&mut self, nuevo: &str) {
        self.contenido = Element::RedisString(nuevo.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }

    /// Agrega un usuario al conjunto de usuarios conectados.
    pub fn agregar_usuario(&mut self, usuario: &str) {
        self.usuarios.insert(usuario.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }

    /// Indica si el contenido es una planilla (una lista anidada).
    pub fn es_planilla(&self) -> bool {
        matches!(self.contenido, Element::List(_))
    }
}
