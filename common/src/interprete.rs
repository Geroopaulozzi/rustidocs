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

/// Implementación del trait `Interpretable` para `ClienteRedis`.
///
/// Interpreta y maneja mensajes de tipo `MensajeRecibido` según el protocolo definido:
///
/// - `JOIN`: suscribe el cliente al documento y registra el usuario.
/// - `EDIT`: aplica una modificación parcial al contenido del documento.
/// - `STATE`: reemplaza completamente el contenido y los usuarios del documento.
/// - `LEAVE`: elimina al usuario de la lista activa.
///
/// Si el mensaje no es válido o no puede parsearse, no se toma ninguna acción.
impl Interpretable for ClienteRedis {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        for k in self.documentos.keys() {
            println!("[DEBUG] Documento registrado: '{}'", k);
        }
        if let Some(msg) = MensajeRecibido::parsear(mensaje, &self.id) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    self.suscribirse_a_documento(canal);
                    self.agregar_usuario(canal.to_string(), &usuario);
                }

                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                } => {
                    self.suscribirse_a_documento(canal);
                    println!(
                        "[DEBUG] EDIT recibido para '{}', reemplazando {}..{} con '{}'",
                        canal, inicio, fin, contenido
                    );
                    self.actualizar_contenido_parcial(canal, inicio, fin, &contenido);
                }
                MensajeRecibido::State {
                    contenido,
                    usuarios,
                } => {
                    self.suscribirse_a_documento(canal);

                    // Reemplazar completamente el contenido (abrir archivo)
                    self.actualizar_contenido(canal, &contenido);

                    // Reemplazar también los usuarios
                    // Si el documento aún no tiene usuarios, sincroniza el estado completo
                    if let Some(doc) = self.documentos.get_mut(canal) {
                        doc.usuarios = usuarios.into_iter().collect();
                    }
                }
                MensajeRecibido::Leave { usuario } => {
                    if let Some(doc) = self.documentos.get_mut(canal) {
                        doc.usuarios.remove(&usuario);
                        println!("[DEBUG] '{}' se fue del documento '{}'", usuario, canal);
                    }
                }
            }
        }
    }
}
