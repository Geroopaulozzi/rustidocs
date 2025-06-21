use crate::cliente_redis::ClienteRedis;
use crate::mensaje::MensajeRecibido;

pub trait Interpretable {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str);
}

impl Interpretable for ClienteRedis {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        if let Some(msg) = MensajeRecibido::parsear(mensaje) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    self.agregar_usuario(canal.to_string(), &usuario);
                }
                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                } => {
                    self.actualizar_contenido_parcial(canal.to_string(), inicio, fin, &contenido);
                }
                MensajeRecibido::State {
                    contenido,
                    usuarios,
                } => {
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
