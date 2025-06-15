use common::cliente_redis::ClienteRedis;
use rand::{distributions::Alphanumeric, Rng};
use common::element::Element;


pub enum Vista {
    Selector,
    Editor,
}

pub struct RedisApp {
    pub conectado: bool,
    pub cliente: ClienteRedis,
    pub usuario: String,
    pub campo_doc: String,
    pub vista: Vista,
    pub mensaje_error: Option<String>,
    pub canal_actual: Option<String>,
}

impl RedisApp {
    pub fn new() -> Self {
        let usuario_id: String = format!(
            "usr_{}",
            rand::thread_rng()
                .sample_iter(&Alphanumeric)
                .take(6)
                .map(char::from)
                .collect::<String>()
        );

        Self {
            conectado: false,
            cliente: ClienteRedis::nuevo(),
            usuario: usuario_id,
            campo_doc: String::new(),
            vista: Vista::Selector,
            mensaje_error: None,
            canal_actual: None,
        }
    }

    pub fn conectar(&mut self) {
        match self.cliente.conectar_a_nodo("nodo1", "127.0.0.1:6379") {
            Ok(_) => {
                self.conectado = true;
                self.mensaje_error = None;
            }
            Err(e) => {
                self.mensaje_error = Some(format!("Error de conexión: {}", e));
            }
        }
    }

    pub fn crear_documento(&mut self) {
        let canal = self.campo_doc.trim();
        if canal.is_empty() {
            self.mensaje_error = Some("El nombre del documento no puede estar vacío.".into());
            return;
        }

        self.cliente.suscribirse("nodo1", canal);
        self.cliente.suscribirse_a_documento(canal);
        self.cliente.agregar_usuario(canal, &self.usuario);
        self.vista = Vista::Editor;
        self.canal_actual = Some(canal.to_string());
    }

    pub fn unirse_a_documento(&mut self, canal: &str) {
        self.cliente.suscribirse("nodo1", canal);
        self.cliente.suscribirse_a_documento(canal);
        self.cliente.agregar_usuario(canal, &self.usuario);
        self.vista = Vista::Editor;
        self.canal_actual = Some(canal.to_string());
    }

    pub fn enviar_edicion(&mut self, inicio: usize, fin: usize, nuevo: &str) {
        if let Some(canal) = &self.canal_actual {
            self.cliente
                .actualizar_contenido_parcial(canal, inicio, fin, nuevo);
        }
    }

    pub fn obtener_contenido_actual(&self) -> String {
        if let Some(canal) = &self.canal_actual {
            if let Some(doc) = self.cliente.obtener_estado(canal) {
                if let Element::RedisString(s) = &doc.contenido {
                    return s.clone();
                }
            }
        }
        String::new()
    }

    pub fn obtener_usuarios(&self) -> Vec<String> {
        if let Some(canal) = &self.canal_actual {
            if let Some(doc) = self.cliente.obtener_estado(canal) {
                return doc.usuarios.iter().cloned().collect();
            }
        }
        vec![]
    }
}
