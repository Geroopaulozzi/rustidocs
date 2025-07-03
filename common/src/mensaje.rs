/// Representa los distintos tipos de mensajes que pueden recibirse por Pub/Sub
/// en el sistema colaborativo de edición de documentos.
///
/// Cada variante refleja una operación del protocolo distribuido usado entre clientes y microservicio:
/// - `Join`: un usuario se une al documento.
/// - `Edit`: un usuario edita parcialmente el contenido.
/// - `State`: sincronización del estado completo del documento.
/// - `Leave`: un usuario abandona el documento.
#[derive(Debug, Clone)]
pub enum MensajeRecibido {
    /// Indica que un usuario se unió a la edición de un documento.
    Join {
        usuario: String,
    },

    /// Representa una edición parcial del contenido de un documento.
    /// Se modifica el rango `[inicio..fin]` con el nuevo `contenido`.
    Edit {
        inicio: usize,
        fin: usize,
        contenido: String,
        usuario: String,
    },

    /// Representa el estado completo del documento, incluyendo contenido y usuarios conectados.
    State {
        contenido: String,
        usuarios: Vec<String>,
    },

    /// Indica que un usuario abandonó la sesión de edición del documento.
    Leave {
        usuario: String,
    },

    Nuevo {
        nombre: String,
    },
}

impl MensajeRecibido {
    /// Intenta parsear un mensaje crudo recibido por Pub/Sub y convertirlo en una variante de `MensajeRecibido`.
    ///
    /// # Argumentos
    /// * `raw` - Cadena completa del mensaje recibido.
    /// * `id_local` - ID del cliente receptor, usado para ignorar mensajes generados por uno mismo.
    ///
    /// # Ejemplos de mensajes válidos:
    /// - `"JOIN|usuario123"`
    /// - `"EDIT|5:10|nuevo texto|otro_usuario"`
    /// - `"STATE|contenido actual|[usuario1,usuario2]"`
    /// - `"LEAVE|usuario123"`
    ///
    /// # Retorna
    /// `Some(MensajeRecibido)` si el mensaje es válido, o `None` si es inválido o corresponde al mismo cliente (`EDIT` propio).
    pub fn parsear(raw: &str, id_local: &str) -> Option<Self> {
        let (tipo, resto) = raw.split_once('|')?;
        match tipo {
            "JOIN" => Self::parsear_join(resto),
            "EDIT" => Self::parsear_edit(resto, id_local),
            "STATE" => Self::parsear_state(resto),
            "LEAVE" => Self::parsear_leave(resto),
            "NUEVO" => Self::parsear_nuevo(resto),
            _ => None,
        }
    }

    /// Parsea un mensaje de tipo `LEAVE|usuario`.
    fn parsear_leave(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Leave {
            usuario: resto.to_string(),
        })
    }

    fn parsear_nuevo(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Nuevo {
            nombre: resto.trim().to_string(),
        })
    }

    /// Parsea un mensaje de tipo `JOIN|usuario`.
    fn parsear_join(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Join {
            usuario: resto.to_string(),
        })
    }

    /// Parsea un mensaje de tipo `EDIT|inicio:fin|contenido|emisor`.
    ///
    /// Ignora el mensaje si el emisor es el mismo que `id_local`.
    fn parsear_edit(resto: &str, id_local: &str) -> Option<Self> {
        let (rango, resto) = resto.split_once('|')?;
        let (inicio, fin) = rango.split_once(':')?;
        let (contenido, id_emisor) = resto.split_once('|')?;

        if id_emisor == id_local {
            return None; // Ignorar si el mensaje es del mismo cliente
        }

        Some(MensajeRecibido::Edit {
            inicio: inicio.parse().ok()?,
            fin: fin.parse().ok()?,
            contenido: contenido.to_string(),
            usuario: id_emisor.to_string(),
        })
    }

    /// Parsea un mensaje de tipo `STATE|contenido|[usuario1,usuario2]`.
    fn parsear_state(resto: &str) -> Option<Self> {
        let (contenido, lista_usuarios) = resto.split_once('|')?;
        let usuarios: Vec<String> = lista_usuarios
            .trim_matches(&['[', ']'][..])
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        Some(MensajeRecibido::State {
            contenido: contenido.to_string(),
            usuarios,
        })
    }
}
