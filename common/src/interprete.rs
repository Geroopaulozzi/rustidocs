use crate::cliente_redis::ClienteRedis;
use crate::mensaje::MensajeRecibido;

pub trait Interpretable {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str);
}

impl Interpretable for ClienteRedis {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        println!("[DEBUG] interpretando mensaje en canal '{}'", canal);
        for k in self.documentos.keys() {
            println!("[DEBUG] Documento registrado: '{}'", k);
        }
        if let Some(msg) = MensajeRecibido::parsear(mensaje, &self.id) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    println!("[DEBUG] Suscribiéndose a documento '{}'", canal);
                    self.suscribirse_a_documento(canal);
                    self.agregar_usuario(canal.to_string(), &usuario);
                }

                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                } => {
                    println!("[DEBUG] Suscribiéndose a documento '{}'", canal);
                    self.suscribirse_a_documento(canal);
                    println!(
                        "[DEBUG] EDIT recibido para '{}', reemplazando {}..{} con '{}'",
                        canal, inicio, fin, contenido
                    );
                    self.actualizar_contenido_parcial(canal.to_string(), inicio, fin, &contenido);
                }
                MensajeRecibido::State {
                    contenido,
                    usuarios,
                } => {
                    self.suscribirse_a_documento(canal);

                    // Reemplazar completamente el contenido (abrir archivo)
                    self.actualizar_contenido_parcial(canal.to_string(), 0, usize::MAX, &contenido);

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
