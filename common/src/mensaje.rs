//! Representación de mensajes recibidos por Pub/Sub y su parser.
//!
//! Este módulo define la enum `MensajeRecibido`, que encapsula los tres tipos
//! de mensajes que puede recibir un cliente mediante el canal Pub/Sub:
//!
//! - `JOIN|usuario` → Agrega un usuario a un documento.
//! - `EDIT|inicio:fin|contenido` → Edita una porción del contenido.
//! - `STATE|contenido|[usuario1,usuario2,...]` → Estado completo del documento.
//!
//! También incluye la función `parsear` que transforma un mensaje crudo (`&str`) en
//! una variante estructurada de `MensajeRecibido`.

/// Enum que representa los tipos de mensajes soportados en el sistema Pub/Sub.
#[derive(Debug, Clone)]
pub enum MensajeRecibido {
    /// Usuario se une a un documento.
    Join {
        usuario: String,
    },
    /// Edición parcial de un documento.
    Edit {
        inicio: usize,
        fin: usize,
        contenido: String,
    },
    /// Estado completo de un documento (contenido + usuarios).
    State {
        contenido: String,
        usuarios: Vec<String>,
    },
}

impl MensajeRecibido {
    /// Parsea un mensaje crudo (`&str`) a una variante de `MensajeRecibido`.
    ///
    /// Devuelve `None` si el formato no es válido o no corresponde a ninguna variante conocida.
    ///
    /// # Ejemplos
    /// - `"JOIN|pepe"` → `Some(MensajeRecibido::Join { usuario: "pepe" })`
    /// - `"EDIT|5:10|hola"` → `Some(MensajeRecibido::Edit { ... })`
    /// - `"STATE|abc|[juan,ana]"` → `Some(MensajeRecibido::State { ... })`
    pub fn parsear(raw: &str) -> Option<Self> {
        let (tipo, resto) = raw.split_once('|')?;
        match tipo {
            "JOIN" => Self::parsear_join(resto),
            "EDIT" => Self::parsear_edit(resto),
            "STATE" => Self::parsear_state(resto),
            _ => None,
        }
    }

    fn parsear_join(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Join {
            usuario: resto.to_string(),
        })
    }

    fn parsear_edit(resto: &str) -> Option<Self> {
        let (rango, contenido) = resto.split_once('|')?;
        let (inicio, fin) = rango.split_once(':')?;
        Some(MensajeRecibido::Edit {
            inicio: inicio.parse().ok()?,
            fin: fin.parse().ok()?,
            contenido: contenido.to_string(),
        })
    }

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
