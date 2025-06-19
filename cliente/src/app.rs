use common::cliente_redis::ClienteRedis;
use rand::{distributions::Alphanumeric, Rng};
use common::element::Element;
use common::parser::parse_input_to_element;
use common::serializer::serialize_element;
use std::io::Write;


pub enum Vista {
    Selector,
    Editor,
    Consola,
}

pub struct RedisApp {
    pub conectado: bool,
    pub cliente: ClienteRedis,
    pub usuario: String,
    pub campo_doc: String,
    pub vista: Vista,
    pub mensaje_error: Option<String>,
    pub canal_actual: Option<String>,
    pub comando_actual: String,
    pub respuestas_consola: Vec<String>,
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
            comando_actual: String::new(),
            respuestas_consola: vec![],
        }
    }

    pub fn procesar_comando(&mut self) {
        let comando_str = self.comando_actual.trim();
        if comando_str.is_empty() {
            return;
        }

        let element = parse_input_to_element(comando_str);
        self.respuestas_consola.push(format!("> {}", comando_str));

        // 1) Rama especial para SUBSCRIBE
        if let Element::List(ref items) = element {
            if let Some(Element::RedisString(cmd)) = items.get(0) {
                if cmd.eq_ignore_ascii_case("SUBSCRIBE") {
                    // Fase A: enviamos el SUBSCRIBE
                    let mut ok = false;
                    if let Some(nodo_arc) = self.cliente.nodos.get("nodo1") {
                        if let Ok(mut nodo) = nodo_arc.lock() {
                            if let Some(stream) = nodo.stream.as_mut() {
                                let payload = serialize_element(&element);
                                if stream.write_all(payload.as_bytes()).is_ok()
                                    && stream.flush().is_ok()
                                {
                                    self.respuestas_consola
                                        .push("=> Suscripción enviada, arrancando escucha…".into());
                                    ok = true;
                                } else {
                                    self.respuestas_consola
                                        .push("=> Error al enviar SUBSCRIBE".into());
                                }
                            } else {
                                self.respuestas_consola
                                    .push("=> No hay conexión activa".into());
                            }
                        } else {
                            self.respuestas_consola
                                .push("=> Error al bloquear el nodo".into());
                        }
                    } else {
                        self.respuestas_consola
                            .push("=> Nodo 'nodo1' no encontrado".into());
                    }

                    // Fase B: fuera del préstamo, arrancamos la escucha
                    if ok {
                        self.cliente
                            .iniciar_escucha_si_es_posible("nodo1", &element);
                    }

                    self.comando_actual.clear();
                    return;
                }
            }
        }

        // 2) Resto de comandos (SET, GET, PUBLISH, etc.)
        match self.cliente.enviar_elemento("nodo1", &element) {
            Some(Element::ErrorType(msg)) if msg.starts_with("-MOVED") => {
                self.respuestas_consola.push(format!("=> {}", msg));
                self.manejar_redireccion_moved(&msg, &element);
            }
            Some(respuesta) => {
                self.respuestas_consola.push(format!("=> {:?}", respuesta));
            }
            None => {
                self.respuestas_consola
                    .push("=> Error al enviar o recibir".into());
            }
        }

        self.comando_actual.clear();
    }


    pub fn conectar(&mut self) {
        match self.cliente.conectar_a_nodo("nodo1", "127.0.0.1:7000") {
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

    fn extraer_direccion_moved(mensaje: &str) -> Option<String> {
        let partes: Vec<&str> = mensaje.split_whitespace().collect();
        if partes.len() == 3 {
            Some(partes[2].to_string())
        } else {
            None
        }
    }

    fn manejar_redireccion_moved(
        &mut self,
        msg: &str,
        elemento: &Element,
    ) -> Option<Element> {
        let nueva_direccion = Self::extraer_direccion_moved(msg)?;
        self.respuestas_consola.push(format!("Redirigiendo a {}", nueva_direccion));

        self.cliente.desconectar_nodo("nodo1");

        if self.cliente.conectar_a_nodo("nodo1", &nueva_direccion).is_ok() {
            self.respuestas_consola.push(format!("Conectado a {}", nueva_direccion));
            // Reenviamos el comando original
            let retry = self.cliente.enviar_elemento("nodo1", elemento);
            self.respuestas_consola.push(format!("(Reintentado) => {:?}", retry));
            retry
        } else {
            self.respuestas_consola.push(format!("Error al conectar a {}", nueva_direccion));
            None
        }
    }
}


