//! Trait `Interpretable` y su implementación para `ClienteRedis`.
//!
//! Este módulo permite que el cliente interprete mensajes recibidos por Pub/Sub
//! y actúe en consecuencia, modificando el documento correspondiente.
//!
//! Los mensajes se deben parsear con `MensajeRecibido::parsear`, y pueden ser de los tipos:
//!
//! - `Join { usuario }`: Agrega un nuevo usuario al documento.
//! - `Edit { inicio, fin, contenido }`: Aplica una edición parcial al documento.
//! - `State { contenido, usuarios }`: Sincroniza el contenido completo y la lista de usuarios.

use crate::cliente_redis::ClienteRedis;
use crate::mensaje::MensajeRecibido;

/// Trait que define cómo interpretar un mensaje recibido por Pub/Sub.
///
/// Debe ser implementado por cualquier entidad que quiera aplicar los efectos
/// de un mensaje recibido en un canal.
pub trait Interpretable {
    /// Interpreta un mensaje recibido en un canal, aplicando los cambios necesarios.
    ///
    /// # Parámetros
    /// - `canal`: nombre del canal en el que se recibió el mensaje.
    /// - `mensaje`: contenido crudo del mensaje.
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str);
}

impl Interpretable for ClienteRedis {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        if let Some(msg) = MensajeRecibido::parsear(mensaje) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    // Agrega el usuario al documento correspondiente
                    self.agregar_usuario(canal.to_string(), &usuario);
                }
                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                } => {
                    // Aplica una edición parcial sobre el contenido del documento
                    self.actualizar_contenido_parcial(canal.to_string(), inicio, fin, &contenido);
                }
                MensajeRecibido::State {
                    contenido,
                    usuarios,
                } => {
                    // Si el documento aún no tiene usuarios, sincroniza el estado completo
                    if let Some(doc) = self.documentos.get_mut(canal) {
                        if doc.usuarios.is_empty() {
                            doc.usuarios = usuarios.into_iter().collect();
                            self.reemplazar_contenido(canal.to_string(), &contenido);
                        }
                    }
                }
            }
        }
    }
}
//! Trait `Interpretable` y su implementación para `ClienteRedis`.
//!
//! Este módulo permite que el cliente interprete mensajes recibidos por Pub/Sub
//! y actúe en consecuencia, modificando el documento correspondiente.
//!
//! Los mensajes se deben parsear con `MensajeRecibido::parsear`, y pueden ser de los tipos:
//!
//! - `Join { usuario }`: Agrega un nuevo usuario al documento.
//! - `Edit { inicio, fin, contenido }`: Aplica una edición parcial al documento.
//! - `State { contenido, usuarios }`: Sincroniza el contenido completo y la lista de usuarios.

use crate::cliente_redis::ClienteRedis;
use crate::mensaje::MensajeRecibido;

/// Trait que define cómo interpretar un mensaje recibido por Pub/Sub.
///
/// Debe ser implementado por cualquier entidad que quiera aplicar los efectos
/// de un mensaje recibido en un canal.
pub trait Interpretable {
    /// Interpreta un mensaje recibido en un canal, aplicando los cambios necesarios.
    ///
    /// # Parámetros
    /// - `canal`: nombre del canal en el que se recibió el mensaje.
    /// - `mensaje`: contenido crudo del mensaje.
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str);
}

impl Interpretable for ClienteRedis {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        if let Some(msg) = MensajeRecibido::parsear(mensaje) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    // Agrega el usuario al documento correspondiente
                    self.agregar_usuario(canal.to_string(), &usuario);
                }
                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                } => {
                    // Aplica una edición parcial sobre el contenido del documento
                    self.actualizar_contenido_parcial(canal.to_string(), inicio, fin, &contenido);
                }
                MensajeRecibido::State {
                    contenido,
                    usuarios,
                } => {
                    // Si el documento aún no tiene usuarios, sincroniza el estado completo
                    if let Some(doc) = self.documentos.get_mut(canal) {
                        if doc.usuarios.is_empty() {
                            doc.usuarios = usuarios.into_iter().collect();
                            self.reemplazar_contenido(canal.to_string(), &contenido);
                        }
                    }
                }
            }
        }
    }
}
