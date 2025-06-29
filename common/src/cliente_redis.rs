use crate::element::Element;
use crate::errors::Error;
use crate::parser::{element_to_string_comando, extraer_mensaje_pubsub, parse_element};
use crate::serializer::serialize_element;
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

/// Cliente que interactúa con nodos Redis dentro del cluster simulado.
///
/// Permite enviar comandos, publicar y suscribirse a canales Pub/Sub, gestionar documentos
/// colaborativos y manejar la lógica de conexión con nodos, incluyendo redirección `-MOVED`.
#[derive(Clone)]
pub struct ClienteRedis {
    /// Identificador único del cliente.
    pub id: String,

    /// Documentos abiertos actualmente por el cliente (canal → documento).
    pub documentos: HashMap<String, Documento>,

    /// Nodos conocidos por el cliente (ip:puerto → conexión).
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,

    /// Nodo actualmente activo para envío de comandos.
    pub nodo_actual: Option<Arc<Mutex<ConexionNodo>>>,

    /// Historial de mensajes para mostrar en la consola.
    pub log_consola: Arc<Mutex<Vec<String>>>,

    pub user: Option<String>,
    pub password: Option<String>,
}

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

/// Representa una conexión TCP a un nodo del cluster Redis.
pub struct ConexionNodo {
    /// ID del nodo (ip:puerto).
    pub id: String,

    /// Dirección del nodo (ip:puerto).
    pub direccion: String,

    /// Stream TCP para comandos (GET, SET, etc.).
    pub stream_comandos: Option<TcpStream>,

    /// Stream TCP para Pub/Sub (SUBSCRIBE, PUBLISH, etc.).
    pub stream_pubsub: Option<TcpStream>,
}
impl ClienteRedis {
    pub fn nuevo() -> Self {
        let id = Self::generar_id();
        Self {
            id,
            documentos: HashMap::new(),
            nodos: HashMap::new(),
            nodo_actual: None,
            user: Some("camel_case".to_string()),
            password: Some("camel_case".to_string()),
            log_consola: Arc::new(Mutex::new(vec![])),
        }
    }

    fn generar_id() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("cliente-{}", nanos)
    }
    pub fn actualizar_contenido(&mut self, canal: &str, nuevo: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.actualizar_contenido(nuevo);
        } else {
            eprintln!(
                "[WARN] No se encontró el documento '{}' para actualizar su contenido",
                canal
            );
        }
    }

    /// Intenta establecer conexión TCP con un nodo en la dirección dada.
    /// Conecta dos streams (comandos y pubsub) y los guarda como nodo activo.
    ///
    /// # Argumentos
    /// * `direccion` - Dirección IP:puerto del nodo (por ejemplo `"127.0.0.1:7001"`).
    ///
    /// # Retorna
    /// `true` si la conexión fue exitosa, `false` si falló.
    pub fn conectar_a_nodo(&mut self, direccion: &str) -> Result<(), Error> {
        // 1) Conectar stream de comandos
        let mut stream_comandos = TcpStream::connect(direccion).map_err(|err| {
            self.log(&format!(
                "Error al conectar stream_comandos a {}: {}",
                direccion, err
            ));
            Error::ConnectionLost
        })?;

        // 2) Conectar stream de pubsub
        let mut stream_pubsub = TcpStream::connect(direccion).map_err(|err| {
            self.log(&format!(
                "Error al conectar stream_pubsub a {}: {}",
                direccion, err
            ));
            Error::ConnectionLost
        })?;

        // 3) Handshake en stream de comandos
        self.log(&format!(
            "Realizando handshake en stream_comandos a {}",
            direccion
        ));
        self.handshake(&mut stream_comandos)?;

        // 4) Handshake en stream de pubsub
        self.log(&format!(
            "Realizando handshake en stream_pubsub a {}",
            direccion
        ));
        self.handshake(&mut stream_pubsub)?;

        // 5) Crear el nodo con ambos streams
        let nodo = ConexionNodo {
            id: direccion.to_string(),
            direccion: direccion.to_string(),
            stream_comandos: Some(stream_comandos),
            stream_pubsub: Some(stream_pubsub),
        };

        let arc_nodo = Arc::new(Mutex::new(nodo));
        self.nodos
            .insert(direccion.to_string(), Arc::clone(&arc_nodo));
        self.nodo_actual = Some(arc_nodo);

        self.log(&format!("Conectado y autenticado en nodo {}", direccion));
        Ok(())
    }
    pub fn handshake(&self, stream: &mut TcpStream) -> Result<(), Error> {
        if let (Some(user), Some(password)) = (self.user.as_ref(), self.password.as_ref()) {
            let handshake_message =
                Element::RedisString(format!("HELLO AUTH {} {}", user, password));
            match self.enviar_elemento_en_stream(stream, &handshake_message) {
                Some(Element::ErrorType(msg)) => {
                    self.log(&format!("Error en handshake: {}", msg));
                    Err(Error::InvalidCredentials)
                }
                None => Err(Error::ConnectionLost),
                _ => Ok(()),
            }
        } else {
            self.log("Error: usuario o contraseña no configurados");
            Err(Error::NotAuthenticated)
        }
    }
    

    pub fn log(&self, mensaje: &str) {
        if let Ok(mut log) = self.log_consola.lock() {
            log.push(mensaje.to_string());
        }
    }

    /// Envía un Element serializado por el stream especificado y espera una respuesta.
    /// Devuelve el Element recibido como respuesta.
    pub fn enviar_elemento_en_stream(
        &self,
        stream: &mut TcpStream,
        elemento: &Element,
    ) -> Option<Element> {
        let data = serialize_element(elemento);
        if stream.write_all(data.as_bytes()).is_err() {
            self.log("Error al enviar el comando en stream personalizado.");
            return None;
        }

        let mut buffer = [0u8; 1024];
        let n = match stream.read(&mut buffer) {
            Ok(n) => n,
            Err(_) => {
                self.log("Error al leer respuesta del stream personalizado.");
                return None;
            }
        };

        let mut datos = buffer[..n].to_vec();
        let respuesta = match parse_element(&mut datos) {
            Ok(elem) => elem,
            Err(e) => {
                self.log(&format!(
                    "Error al parsear respuesta en stream personalizado: {}",
                    e
                ));
                return None;
            }
        };

        self.log(&format!(
            "> {}\n{:?}",
            element_to_string_comando(elemento),
            respuesta
        ));

        respuesta
    }

    /// Envía un comando Redis serializado al nodo actual y espera una respuesta.
    pub fn enviar_elemento(&mut self, elemento: &Element) -> Option<Element> {
        {
            let mut nodo_bloqueado = self.nodo_actual.as_ref()?.lock().ok()?;
            let stream = nodo_bloqueado.stream_comandos.as_mut()?;

            let data = serialize_element(elemento);
            if stream.write_all(data.as_bytes()).is_err() {
                self.log("Error al enviar el comando.");
                return None;
            }

            let mut buffer = [0u8; 1024];
            let n = match stream.read(&mut buffer) {
                Ok(n) => n,
                Err(_) => {
                    self.log("Error al leer respuesta del nodo.");
                    return None;
                }
            };

            let mut datos = buffer[..n].to_vec();
            let respuesta = match parse_element(&mut datos) {
                Ok(elem) => elem,
                Err(e) => {
                    self.log(&format!("Error al parsear respuesta: {}", e));
                    return None;
                }
            };

            if let Some(Element::ErrorType(msg)) = &respuesta {
                if msg.starts_with("-MOVED") {
                    if let Some(nuevo_ip_port) = msg.split_whitespace().nth(2) {
                        self.log(&format!("Redirigiendo a nuevo nodo: {}", nuevo_ip_port));
                        // Liberar nodo_bloqueado antes de reconectar
                        drop(nodo_bloqueado);
                        return if self.conectar_a_nodo(nuevo_ip_port).is_ok() {
                            self.enviar_elemento(elemento) // Reintentar
                        } else {
                            self.log("Fallo la reconexión al nodo MOVED");
                            None
                        };
                    }
                }
            }

            self.log(&format!(
                "> {}\n{:?}",
                element_to_string_comando(elemento),
                respuesta
            ));

            respuesta
        }
    }

    /// Obtiene el contenido actual del documento en edición.
    pub fn obtener_contenido_documento(&self, nombre: &str) -> String {
        self.documentos
            .get(nombre)
            .and_then(|doc| {
                if let Element::RedisString(ref texto) = doc.contenido {
                    Some(texto.clone())
                } else {
                    None
                }
            })
            .unwrap_or_default()
    }

    pub fn actualizar_contenido_parcial(
        &mut self,
        canal: &str,
        inicio: usize,
        fin: usize,
        nuevo: &str,
    ) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            match &mut doc.contenido {
                Element::RedisString(actual) => {
                    if inicio >= actual.len() {
                        actual.push_str(nuevo);
                        println!("[DEBUG] 📌 Append al final del RedisString");
                    } else if inicio <= actual.len() && fin <= actual.len() && inicio <= fin {
                        actual.replace_range(inicio..fin, nuevo);
                        println!(
                            "[DEBUG] ✏ Modificación en RedisString: {}..{} => '{}'",
                            inicio, fin, nuevo
                        );
                    } else {
                        eprintln!(
                            "[ADVERTENCIA] Rango inválido en RedisString '{}': {}..{}",
                            canal, inicio, fin
                        );
                    }
                    doc.ultima_actualizacion = SystemTime::now();
                }

                Element::List(primary_list) => {
                    // Expandir la lista principal si es necesario
                    if primary_list.len() <= inicio {
                        primary_list.resize(inicio + 1, Element::List(vec![]));
                    }

                    // Asegurar que el elemento en la posición `inicio` sea una lista secundaria
                    if let Element::List(secondary_list) = &mut primary_list[inicio] {
                        if secondary_list.len() <= fin {
                            secondary_list.resize(fin + 1, Element::RedisString(String::new()));
                        }
                        secondary_list[fin] = Element::RedisString(nuevo.to_owned());
                        println!(
                            "[DEBUG] 🧮 Actualizado List[{}][{}] con '{}'",
                            inicio, fin, nuevo
                        );
                    } else {
                        eprintln!(
                            "[ADVERTENCIA] Elemento en List[{}] no es una sublista en '{}'",
                            inicio, canal
                        );
                    }

                    doc.ultima_actualizacion = SystemTime::now();
                }

                other => {
                    eprintln!(
                        "[ADVERTENCIA] Tipo de contenido no soportado en '{}': {:?}",
                        canal, other
                    );
                }
            }
        } else {
            eprintln!(
                "[ADVERTENCIA] No se encontró el documento asociado al canal '{}'",
                canal
            );
        }
    }

    pub fn publicar_mensaje(&mut self, canal: &str, mensaje: &str) -> bool {
        let comando = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(canal.into()),
            Element::RedisString(mensaje.into()),
        ]);

        self.enviar_elemento(&comando).is_some()
    }

    /// Se conecta al canal Pub/Sub especificado y lanza un thread para escuchar mensajes.
    pub fn suscribirse_a_canal(
        &mut self,
        canal: &str,
        tx: std::sync::mpsc::Sender<(String, String)>,
    ) -> bool {
        let nodo = match self.nodo_actual.as_ref() {
            Some(nodo) => nodo,
            None => {
                self.log("No hay nodo_actual configurado al suscribirse");
                return false;
            }
        };

        let mut nodo_lock = match nodo.lock() {
            Ok(lock) => lock,
            Err(_) => {
                self.log("No se pudo lockear nodo_actual");
                return false;
            }
        };

        let stream = match nodo_lock.stream_pubsub.as_mut() {
            Some(s) => s,
            None => {
                self.log("No hay stream_pubsub disponible");
                return false;
            }
        };

        // Enviar el SUBSCRIBE usando tu método reutilizable
        let comando = Element::List(vec![
            Element::RedisString("SUBSCRIBE".to_string()),
            Element::RedisString(canal.to_string()),
        ]);
        if self.enviar_elemento_en_stream(stream, &comando).is_none() {
            self.log(&format!("Falló el SUBSCRIBE al canal '{}'", canal));
            return false;
        }

        // Clonar el stream para el hilo de escucha
        let mut stream_clon = match stream.try_clone() {
            Ok(s) => s,
            Err(e) => {
                self.log(&format!("Error clonando stream_pubsub: {}", e));
                return false;
            }
        };

        let canal_clonado = canal.to_string();
        thread::spawn(move || {
            let mut buffer = [0u8; 2048];
            loop {
                match stream_clon.read(&mut buffer) {
                    Ok(n) if n > 0 => {
                        let mut datos = buffer[..n].to_vec();
                        if let Ok(Some(msg)) = parse_element(&mut datos) {
                            if let Some(mensaje) = extraer_mensaje_pubsub(&msg) {
                                let _ = tx.send((canal_clonado.clone(), mensaje));
                            }
                        }
                    }
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        });

        true
    }

    pub fn cerrar_documento(&mut self, nombre: &str) {
        if let Some(doc) = self.documentos.remove(nombre) {
            let mensaje = format!("LEAVE|{}", self.id);
            self.publicar_mensaje(nombre, &mensaje);
            self.desuscribirse_de_canal(nombre);
            println!("[INFO] Cerrado el documento '{}'", doc.nombre);
        } else {
            println!(
                "[WARN] Intento de cerrar documento no abierto: '{}'",
                nombre
            );
        }
    }

    pub fn desuscribirse_de_canal(&mut self, canal: &str) {
        let nodo = match &self.nodo_actual {
            Some(nodo) => nodo,
            None => {
                self.log("No hay nodo_actual configurado al desuscribirse");
                return;
            }
        };

        let mut nodo_lock = match nodo.lock() {
            Ok(lock) => lock,
            Err(_) => {
                self.log("No se pudo lockear nodo_actual");
                return;
            }
        };

        let stream = match nodo_lock.stream_pubsub.as_mut() {
            Some(s) => s,
            None => {
                self.log("No hay stream_pubsub disponible");
                return;
            }
        };

        let comando = Element::List(vec![
            Element::RedisString("UNSUBSCRIBE".into()),
            Element::RedisString(canal.to_string()),
        ]);

        match self.enviar_elemento_en_stream(stream, &comando) {
            Some(resp) => {
                self.log(&format!(
                    "UNSUBSCRIBE enviado para '{}', respuesta: {:?}",
                    canal, resp
                ));
            }
            None => {
                eprintln!("[ERROR] No se pudo enviar UNSUBSCRIBE para '{}'", canal);
            }
        }
    }

    pub fn desuscribirse_de_todo(&mut self) {
        let nodo_arc = match &self.nodo_actual {
            Some(nodo) => nodo,
            None => {
                self.log("No hay nodo_actual configurado al desuscribirse de todos");
                return;
            }
        };

        let mut nodo = match nodo_arc.lock() {
            Ok(lock) => lock,
            Err(_) => {
                self.log("No se pudo lockear nodo_actual");
                return;
            }
        };

        let stream = match nodo.stream_pubsub.as_mut() {
            Some(s) => s,
            None => {
                self.log("No hay stream_pubsub disponible");
                return;
            }
        };

        // Enviar UNSUBSCRIBE sin argumentos (todos) usando Element + enviar_elemento_en_stream
        let comando = Element::List(vec![Element::RedisString("UNSUBSCRIBE".into())]);

        match self.enviar_elemento_en_stream(stream, &comando) {
            Some(Element::List(respuestas)) => {
                self.log("Enviado UNSUBSCRIBE a todos los canales.");
                for respuesta in respuestas {
                    if let Element::List(partes) = respuesta {
                        if partes.len() >= 2 {
                            if let Element::RedisString(canal) = &partes[1] {
                                self.documentos.remove(canal);
                                self.log(&format!(" Desuscripto del canal '{}'", canal));
                            }
                        }
                    }
                }
            }
            Some(resp) => {
                self.log(&format!("Respuesta inesperada de UNSUBSCRIBE: {:?}", resp));
            }
            None => {
                self.log("Error al enviar UNSUBSCRIBE a todos los canales.");
            }
        }
    }

    pub fn abrir_documento(&mut self, nombre: &str) -> Result<Option<Element>, String> {
        let comando = Element::List(vec![
            Element::RedisString("GET".to_string()),
            Element::RedisString(nombre.to_string()),
        ]);

        match self.enviar_elemento(&comando) {
            Some(Element::RedisString(contenido)) => {
                self.suscribirse_a_documento(nombre);
                let join_msg = format!("JOIN|{}", self.id);
                self.publicar_mensaje(nombre, &join_msg);

                Ok(Some(Element::RedisString(contenido)))
            }
            Some(Element::ErrorType(err)) => Err(format!("Error: {}", err)),
            Some(_) => Ok(None), // Contenido inesperado
            None => Err("No se recibió respuesta del nodo".to_string()),
        }
    }

    pub fn agregar_usuario(&mut self, canal: String, usuario: &str) {
        self.suscribirse_a_documento(&canal);
        if let Some(doc) = self.documentos.get_mut(&canal) {
            doc.usuarios.insert(usuario.to_string());
        }
    }

    pub fn obtener_direccion_actual(&self) -> Option<String> {
        self.nodo_actual
            .as_ref()
            .and_then(|arc| arc.lock().ok().map(|nodo| nodo.direccion.clone()))
    }

    pub fn limpiar_canal(&mut self, canal: &str) {
        // Eliminar el documento si está asociado al canal
        self.documentos.remove(canal);

        // Eliminar canal del stream de Pub/Sub si corresponde
        if let Some(nodo_arc) = &self.nodo_actual {
            if let Ok(mut nodo) = nodo_arc.lock() {
                if let Some(stream) = nodo.stream_pubsub.as_mut() {
                    let comando = Element::List(vec![
                        Element::RedisString("UNSUBSCRIBE".to_string()),
                        Element::RedisString(canal.to_string()),
                    ]);
                    let data = serialize_element(&comando);
                    if let Err(e) = stream.write_all(data.as_bytes()) {
                        self.log(&format!(
                            "Error al desuscribirse de canal '{}': {}",
                            canal, e
                        ));
                    } else {
                        self.log(&format!("Enviado UNSUBSCRIBE para canal '{}'", canal));
                    }
                }
            }
        }
    }

    pub fn suscribirse_a_documento(&mut self, canal: &str) {
        if !self.documentos.contains_key(canal) {
            self.documentos
                .insert(canal.to_string(), Documento::nuevo(canal));
        }
    }
    pub fn obtener_estado(&self, canal: &str) -> Option<Documento> {
        self.documentos.get(canal).cloned()
    }
}

impl Documento {
    pub fn nuevo(nombre: &str) -> Self {
        Self {
            nombre: nombre.to_string(),
            contenido: Element::RedisString(String::new()), // Por defecto: texto
            usuarios: HashSet::new(),
            ultima_actualizacion: SystemTime::UNIX_EPOCH,
        }
    }

    pub fn actualizar_contenido(&mut self, nuevo: &str) {
        self.contenido = Element::RedisString(nuevo.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }

    pub fn agregar_usuario(&mut self, usuario: &str) {
        self.usuarios.insert(usuario.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }

    pub fn es_planilla(&self) -> bool {
        matches!(self.contenido, Element::List(_))
    }
}
