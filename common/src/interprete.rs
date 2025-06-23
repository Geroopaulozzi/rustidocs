use crate::cliente_redis::ClienteRedis;
use crate::mensaje::MensajeRecibido;

/// Trait que define la capacidad de interpretar un mensaje recibido en un canal Pub/Sub.
///
/// Implementaciones de este trait pueden definir cómo reaccionar ante distintos tipos de
/// mensajes estructurados, como `JOIN`, `EDIT`, `STATE` y `LEAVE`, recibidos desde un canal.
///
/// Este trait permite desacoplar el manejo de mensajes del mecanismo de recepción.
pub trait Interpretable {
    /// Procesa un mensaje recibido en un canal específico.
    ///
    /// # Argumentos
    /// * `canal` - Nombre del canal donde se recibió el mensaje.
    /// * `mensaje` - Contenido textual del mensaje.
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
