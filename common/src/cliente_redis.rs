use crate::element::Element;
use crate::parser::{element_to_string_comando, extraer_mensaje_pubsub, parse_element};
use crate::serializer::serialize_element;
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::SystemTime;
use crate::errors::Error;

#[derive(Clone)]
pub struct ClienteRedis {
    pub documentos: HashMap<String, Documento>,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
    pub nodo_actual: Option<Arc<Mutex<ConexionNodo>>>,
    pub log_consola: Arc<Mutex<Vec<String>>>,
    pub user: Option<String>,
    pub password: Option<String>,
}

#[derive(Clone)]
pub struct Documento {
    pub nombre: String,
    pub contenido: Element,
    pub usuarios: HashSet<String>,
    pub ultima_actualizacion: SystemTime,
}

pub struct ConexionNodo {
    pub id: String,
    pub direccion: String,
    pub stream_comandos: Option<TcpStream>,
    pub stream_pubsub: Option<TcpStream>,
}
impl ClienteRedis {
    pub fn nuevo() -> Self {
        ClienteRedis {
            documentos: HashMap::new(),
            nodos: HashMap::new(),
            nodo_actual: None,
            log_consola: Arc::new(Mutex::new(Vec::new())),
            user: Some("camel_case".to_string()),
            password: Some("camel_case".to_string()),
        }
    }

    pub fn conectar_a_nodo(&mut self, direccion: &str) -> Result<(),Error> {
        match TcpStream::connect(direccion) {
            Ok(stream) => {
                
                let nodo = ConexionNodo {
                    id: direccion.to_string(),
                    direccion: direccion.to_string(),
                    stream_comandos: Some(stream),
                    stream_pubsub: None,
                };

                let arc_nodo = Arc::new(Mutex::new(nodo));
                self.nodos
                    .insert(direccion.to_string(), Arc::clone(&arc_nodo));
                self.nodo_actual = Some(arc_nodo);

                self.log(&format!("Conectando a nodo {}", direccion));
                self.handshake()
            }
            Err(err) => {
                self.log(&format!("Error al conectar a nodo {}: {}", direccion, err));
                Err(Error::ConnectionLost)
            }
        }
    }
    
    pub fn handshake(&mut self) -> Result<(), Error> {
        if let (Some(user), Some(password)) = (self.user.as_ref(), self.password.as_ref()) {

            let handshake_message = Element::RedisString(format!("HELLO AUTH {} {}", user, password));
            match self.enviar_elemento(&handshake_message){
                Some(Element::ErrorType(_)) => Err(Error::InvalidCredentials),
                None => Err(Error::ConnectionLost),
                _ => Ok(()),
            }
        }else{
            Err(Error::NotAuthenticated)
        }
        
    }

    pub fn log(&self, mensaje: &str) {
        if let Ok(mut log) = self.log_consola.lock() {
            log.push(mensaje.to_string());
        }
    }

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
                        if self.conectar_a_nodo(nuevo_ip_port).is_ok() {
                            return self.enviar_elemento(elemento); // Reintentar
                        } else {
                            self.log("Fallo la reconexión al nodo MOVED");
                            return None;
                        }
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
    pub fn obtener_contenido_documento(&self, _nombre: &str) -> String {
        // A implementar más adelante
        "".to_string()
    }

    /// Actualiza el contenido interno del documento editado.
    pub fn actualizar_contenido_documento(&mut self, _nombre: &str, _contenido: &str) {
        // A implementar más adelante
    }

    /// Envía una edición del documento por Pub/Sub.
    pub fn enviar_edicion_pubsub(&mut self, _nombre: &str, _nuevo_contenido: &str) {
        // A implementar más adelante
    }

    pub fn suscribirse_a_canal<F>(&mut self, direccion: &str, canal: &str, callback: F) -> bool
    where
        F: Fn(String) + Send + 'static,
    {
        match TcpStream::connect(direccion) {
            Ok(mut stream) => {
                // Enviar SUBSCRIBE
                let subscribe = Element::List(vec![
                    Element::RedisString("SUBSCRIBE".to_string()),
                    Element::RedisString(canal.to_string()),
                ]);
                let data = serialize_element(&subscribe);
                if stream.write_all(data.as_bytes()).is_err() {
                    self.log("Error al enviar SUBSCRIBE.");
                    return false;
                }

                self.log(&format!("Suscripto a canal '{}'", canal));

                // Clon del stream para el hilo
                let mut stream_clon = match stream.try_clone() {
                    Ok(s) => s,
                    Err(_) => return false,
                };

                // Clon del log para el hilo
                let log_consola = Arc::clone(&self.log_consola);

                // Hilo de lectura
                thread::spawn(move || {
                    let mut buffer = [0u8; 2048];
                    loop {
                        match stream_clon.read(&mut buffer) {
                            Ok(n) if n > 0 => {
                                let mut datos = buffer[..n].to_vec();
                                if let Ok(Some(msg)) = parse_element(&mut datos) {
                                    if let Some(mensaje) = extraer_mensaje_pubsub(&msg) {
                                        callback(mensaje);
                                    }
                                }
                            }
                            Ok(_) => continue,
                            Err(_) => {
                                if let Ok(mut log) = log_consola.lock() {
                                    log.push("🔌 Hilo de suscripción cerrado.".into());
                                }
                                break;
                            }
                        }
                    }
                });

                // Guardar stream para futura desuscripción
                if let Some(nodo_arc) = &self.nodo_actual {
                    if let Ok(mut nodo) = nodo_arc.lock() {
                        nodo.stream_pubsub = Some(stream);
                    }
                }

                true
            }
            Err(err) => {
                self.log(&format!("Error al conectar: {}", err));
                false
            }
        }
    }

    pub fn publicar_mensaje(&mut self, canal: &str, mensaje: &str) -> bool {
        let comando = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(canal.into()),
            Element::RedisString(mensaje.into()),
        ]);

        match self.enviar_elemento(&comando) {
            Some(Element::Integer(_)) => true, // éxito
            Some(Element::ErrorType(e)) => {
                self.log(&format!("Error al publicar: {}", e));
                false
            }
            _ => {
                self.log("Respuesta inesperada al publicar.");
                false
            }
        }
    }

    pub fn desuscribirse_de_todo(&mut self) {
        if let Some(nodo_arc) = &self.nodo_actual {
            if let Ok(mut nodo) = nodo_arc.lock() {
                if let Some(stream) = nodo.stream_pubsub.as_mut() {
                    // Enviar UNSUBSCRIBE sin argumentos (todos)
                    let unsubscribe =
                        Element::List(vec![Element::RedisString("UNSUBSCRIBE".into())]);
                    let data = serialize_element(&unsubscribe);

                    if let Err(e) = stream.write_all(data.as_bytes()) {
                        self.log(&format!("Error al enviar UNSUBSCRIBE: {}", e));
                        return;
                    }

                    self.log(" Enviado UNSUBSCRIBE a todos los canales.");

                    // Leer respuesta (esperamos una lista de ["unsubscribe", canal, count] por cada canal)
                    let mut buffer = [0u8; 2048];
                    if let Ok(n) = stream.read(&mut buffer) {
                        let mut datos = buffer[..n].to_vec();
                        if let Ok(Some(Element::List(respuestas))) = parse_element(&mut datos) {
                            for respuesta in respuestas {
                                if let Element::List(partes) = respuesta {
                                    if partes.len() >= 2 {
                                        if let Element::RedisString(canal) = &partes[1] {
                                            self.documentos.remove(canal);
                                            self.log(&format!(
                                                " Desuscripto del canal '{}'",
                                                canal
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    //funciones a implementar:
    pub fn agregar_usuario(&mut self, _canal: String, _usuario: &str) {}
    pub fn actualizar_contenido_parcial(
        &mut self,
        _canal: String,
        _inicio: usize,
        _fin: usize,
        _contenido: &str,
    ) {
    }
    pub fn reemplazar_contenido(&mut self, _canal: String, _contenido: &str) {}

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

// #[test]
// fn test_nuevo_cliente_esta_vacio() {
//     let cliente = ClienteRedis::nuevo();
//     assert!(cliente.documentos.is_empty());
//     assert!(cliente.nodos.is_empty());
// }

// #[test]
// fn test_suscribirse_a_documento_crea_documento() {
//     let mut cliente = ClienteRedis::nuevo();
//     let canal = "doc1";
//     cliente.suscribirse_a_documento(canal);

//     assert!(cliente.documentos.contains_key(canal));
//     let doc = cliente.documentos.get(canal).unwrap();
//     assert_eq!(doc.nombre, canal);
//     assert_eq!(doc.usuarios.len(), 0);
//     match &doc.contenido {
//         Element::RedisString(s) => assert!(s.is_empty()),
//         _ => panic!("Contenido no es RedisString vacío"),
//     }
// }

// #[test]
// fn test_actualizar_contenido_total() {
//     let mut cliente = ClienteRedis::nuevo();
//     let canal = "doc1";
//     cliente.suscribirse_a_documento(canal);
//     cliente.actualizar_contenido(canal, "hola mundo");

//     let doc = cliente.documentos.get(canal).unwrap();
//     match &doc.contenido {
//         Element::RedisString(s) => assert_eq!(s, "hola mundo"),
//         _ => panic!("Contenido no es RedisString"),
//     }
// }

// #[test]
// fn test_actualizar_contenido_parcial() {
//     let mut cliente = ClienteRedis::nuevo();
//     let canal = "doc1";
//     cliente.suscribirse_a_documento(canal);
//     cliente.actualizar_contenido(canal, "hola mundo");
//     cliente.actualizar_contenido_parcial(canal, 5, 10, "Rust");

//     let doc = cliente.documentos.get(canal).unwrap();
//     match &doc.contenido {
//         Element::RedisString(s) => assert_eq!(s, "hola Rust"),
//         _ => panic!("Contenido no es RedisString"),
//     }
// }

// #[test]
// fn test_agregar_usuario() {
//     let mut cliente = ClienteRedis::nuevo();
//     let canal = "doc1";
//     cliente.suscribirse_a_documento(canal);
//     cliente.agregar_usuario(canal, "user1");

//     let doc = cliente.documentos.get(canal).unwrap();
//     assert!(doc.usuarios.contains("user1"));
// }
