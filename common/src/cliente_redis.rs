use crate::element::Element;
use crate::parser::{element_to_string_comando, extraer_mensaje_pubsub, parse_element};
use crate::serializer::serialize_element;
use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone)]
pub struct ClienteRedis {
    pub id: String,
    pub documentos: HashMap<String, Documento>,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
    pub nodo_actual: Option<Arc<Mutex<ConexionNodo>>>,
    pub log_consola: Arc<Mutex<Vec<String>>>,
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
        let id = Self::generar_id();
        Self {
            id,
            documentos: HashMap::new(),
            nodos: HashMap::new(),
            nodo_actual: None,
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

    pub fn conectar_a_nodo(&mut self, direccion: &str) -> bool {
        match TcpStream::connect(direccion) {
            Ok(stream_comandos) => match TcpStream::connect(direccion) {
                Ok(stream_pubsub) => {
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

                    self.log(&format!("Conectado a nodo {}", direccion));
                    true
                }
                Err(e) => {
                    self.log(&format!("Error conectando stream_pubsub: {}", e));
                    false
                }
            },
            Err(err) => {
                self.log(&format!("Error al conectar a nodo {}: {}", direccion, err));
                false
            }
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
                        if self.conectar_a_nodo(nuevo_ip_port) {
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

    pub fn suscribirse_a_canal(
        direccion: &str,
        canal: &str,
        tx: std::sync::mpsc::Sender<(String, String)>,
    ) -> bool {
        match TcpStream::connect(direccion) {
            Ok(mut stream) => {
                let subscribe = Element::List(vec![
                    Element::RedisString("SUBSCRIBE".to_string()),
                    Element::RedisString(canal.to_string()),
                ]);
                let data = serialize_element(&subscribe);
                if stream.write_all(data.as_bytes()).is_err() {
                    return false;
                }

                let mut stream_clon = match stream.try_clone() {
                    Ok(s) => s,
                    Err(_) => return false,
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
            Err(_) => false,
        }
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
        let comando = format!("UNSUBSCRIBE {}\r\n", canal);

        if let Some(nodo) = &self.nodo_actual {
            if let Ok(mut nodo_lock) = nodo.lock() {
                if let Some(stream) = nodo_lock.stream_pubsub.as_mut() {
                    if let Err(e) = stream.write_all(comando.as_bytes()) {
                        eprintln!(
                            "[ERROR] No se pudo enviar UNSUBSCRIBE para '{}': {}",
                            canal, e
                        );
                    } else {
                        println!("[INFO] UNSUBSCRIBE enviado para '{}'", canal);
                    }
                }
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

    pub fn abrir_documento(&mut self, nombre: &str) -> Result<Option<Element>, String> {
        let comando = Element::List(vec![
            Element::RedisString("GET".to_string()),
            Element::RedisString(nombre.to_string()),
        ]);

        match self.enviar_elemento(&comando) {
            Some(Element::RedisString(contenido)) => {
                // Suscribirse al canal si el GET fue exitoso
                self.suscribirse_a_documento(nombre);

                // let nuevo_msg = format!("NUEVO|{}", nombre);
                // self.publicar_mensaje("canal_control", &nuevo_msg);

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
