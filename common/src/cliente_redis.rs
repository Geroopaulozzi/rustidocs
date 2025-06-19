use std::collections::{HashMap, HashSet};
use std::io::Result;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;
use crate::element::Element;
use crate::serializer::serialize_element;
use std::io::{Write, BufReader, BufRead};
use crate::parser::{parse_element, parse_input_to_element, extract_str};
use std::thread;
use std::time::Duration;
use std::io::Read;


#[derive(Clone)]
pub struct ClienteRedis {
    pub documentos: HashMap<String, Documento>,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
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
    pub stream: Option<TcpStream>,
}

impl ClienteRedis {
    pub fn nuevo() -> Self {
        Self {
            documentos: HashMap::new(),
            nodos: HashMap::new(),
            log_consola: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn conectar_a_nodo(&mut self, id: &str, direccion: &str) -> Result<()> {
        let stream = TcpStream::connect(direccion)?;
        self.nodos.insert(
            id.to_string(),
            Arc::new(Mutex::new(ConexionNodo {
                id: id.to_string(),
                direccion: direccion.to_string(),
                stream: Some(stream),
            })),
        );
        Ok(())
    }

    pub fn suscribirse(&mut self, nodo_id: &str, canal: &str) {
        let sub_cmd = Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString(canal.into()),
        ]);
        let serialized = serialize_element(&sub_cmd);
        println!("[DEBUG] Enviando SUBSCRIBE:\n{}", serialized);

        if let Some(nodo_arc) = self.nodos.get(nodo_id) {
            if let Ok(mut nodo) = nodo_arc.lock() {
                if let Some(stream) = nodo.stream.as_mut() {
                    let _ = stream.write_all(serialized.as_bytes());
                }
            }
        }
    }

    pub fn suscribirse_a_documento(&mut self, canal: &str) {
        self.documentos
            .entry(canal.to_string())
            .or_insert_with(|| Documento::nuevo(canal));
    }

    pub fn publicar(&self, canal: &str, mensaje: &str) -> Result<()> {
        println!("[PUBLICAR] Canal: {}, Mensaje: {}", canal, mensaje);
        Ok(())
    }

    pub fn actualizar_contenido(&mut self, canal: &str, nuevo_contenido: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.actualizar_contenido(nuevo_contenido);
        }
    }

    pub fn actualizar_contenido_parcial(&mut self, canal: &str, inicio: usize, fin: usize, nuevo: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            if let Element::RedisString(ref mut actual) = doc.contenido {
                if inicio <= actual.len() && fin <= actual.len() && inicio <= fin {
                    actual.replace_range(inicio..fin, nuevo);
                    doc.ultima_actualizacion = SystemTime::now();
                }
            }
        }
    }

    pub fn reemplazar_contenido(&mut self, canal: &str, nuevo: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.actualizar_contenido(nuevo);
        }
    }

    pub fn agregar_usuario(&mut self, canal: &str, usuario: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.agregar_usuario(usuario);
        }
    }

    pub fn obtener_estado(&self, canal: &str) -> Option<&Documento> {
        self.documentos.get(canal)
    }

    pub fn enviar_elemento(&self, nodo_id: &str, elem: &Element) -> Option<Element> {
        let conexion_arc = self.nodos.get(nodo_id)?.clone(); 
        let mut conexion = conexion_arc.lock().ok()?;        
        let stream = conexion.stream.as_mut()?;              

        let serializado = serialize_element(elem);
        stream.write_all(serializado.as_bytes()).ok()?;
        stream.flush().ok()?;

        let mut reader = BufReader::new(stream);
        let mut respuesta = String::new();
        reader.read_line(&mut respuesta).ok()?;

        let mut buffer = respuesta.into_bytes();
        parse_element(&mut buffer).ok().flatten()
    }

    pub fn desconectar_nodo(&mut self, nodo_id: &str) {
        self.nodos.remove(nodo_id);
    }

    pub fn iniciar_escucha_si_es_posible(&mut self, nodo_id: &str, elem: &Element) {
        if let Element::List(items) = elem {
            if let Some(Element::RedisString(cmd)) = items.get(0) {
                if cmd.eq_ignore_ascii_case("SUBSCRIBE") {
                    self.escuchar_mensajes_pubsub(nodo_id);
                }
            }
        }
    }

    pub fn escuchar_mensajes_pubsub(&mut self, nodo_id: &str) {
        if let Some(conexion_arc) = self.nodos.get(nodo_id).cloned() {
            if let Ok(guard) = conexion_arc.lock() {
                if let Some(stream) = &guard.stream {
                   if let Ok(clonado) = stream.try_clone() {
                        let stream = Arc::new(Mutex::new(clonado));
                        let canales = Arc::new(Mutex::new(HashMap::new()));
                        let log = self.log_consola.clone(); // ← clone fuera del closure

                        std::thread::spawn(move || {
                            ClienteRedis::loop_escucha_pubsub(stream, canales, log);
                        });
                    }
                }
            }
        }
    }

    fn loop_escucha_pubsub(
        stream: Arc<Mutex<TcpStream>>,
        canales: Arc<Mutex<HashMap<String, Vec<String>>>>,
        log: Arc<Mutex<Vec<String>>>,
    ) {
        let reader = match stream.lock() {
            Ok(s) => match s.try_clone() {
                Ok(clonado) => BufReader::new(clonado),
                Err(_) => return,
            },
            Err(_) => return,
        };
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        let mut reader = reader;

        loop {
            match reader.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(_) => break,
            }

            while let Ok(Some(elem)) = parse_element(&mut buf) {
                Self::procesar_mensaje_pubsub(elem, &canales, &log);
            }

            thread::sleep(Duration::from_millis(50));
        }
    }

    fn procesar_mensaje_pubsub(
        elem: Element,
        canales: &Arc<Mutex<HashMap<String, Vec<String>>>>,
        log: &Arc<Mutex<Vec<String>>>,
    ) {
        if let Element::List(items) = elem {
            if let Some(Element::RedisString(cmd)) = items.first() {
                let cmd_lower = cmd.to_lowercase();

                match cmd_lower.as_str() {
                    "subscribe" => {
                        if let Some(Element::RedisString(canal)) = items.get(1) {
                            if let Ok(mut mapa) = canales.lock() {
                                mapa.entry(canal.clone()).or_default();
                            }
                            if let Ok(mut l) = log.lock() {
                                l.push(format!("[SUBSCRIBED] {}", canal));
                            }
                        }
                    }

                    "unsubscribe" => {
                        if let Some(Element::RedisString(canal)) = items.get(1) {
                            if let Ok(mut mapa) = canales.lock() {
                                mapa.remove(canal);
                            }
                            if let Ok(mut l) = log.lock() {
                                l.push(format!("[UNSUBSCRIBED] {}", canal));
                            }
                        }
                    }

                    "message" => {
                        if let (Some(Element::RedisString(canal)), Some(Element::RedisString(mensaje))) =
                            (items.get(1), items.get(2))
                        {
                            if let Ok(mut mapa) = canales.lock() {
                                mapa.entry(canal.clone()).or_default().push(mensaje.clone());
                            }
                            if let Ok(mut l) = log.lock() {
                                l.push(format!("[PUB] {} ← {}", canal, mensaje));
                            }
                        }
                    }

                    _ => {
                    }
                }
            }
        }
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

#[test]
fn test_nuevo_cliente_esta_vacio() {
    let cliente = ClienteRedis::nuevo();
    assert!(cliente.documentos.is_empty());
    assert!(cliente.nodos.is_empty());
}

#[test]
fn test_suscribirse_a_documento_crea_documento() {
    let mut cliente = ClienteRedis::nuevo();
    let canal = "doc1";
    cliente.suscribirse_a_documento(canal);

    assert!(cliente.documentos.contains_key(canal));
    let doc = cliente.documentos.get(canal).unwrap();
    assert_eq!(doc.nombre, canal);
    assert_eq!(doc.usuarios.len(), 0);
    match &doc.contenido {
        Element::RedisString(s) => assert!(s.is_empty()),
        _ => panic!("Contenido no es RedisString vacío"),
    }
}

#[test]
fn test_actualizar_contenido_total() {
    let mut cliente = ClienteRedis::nuevo();
    let canal = "doc1";
    cliente.suscribirse_a_documento(canal);
    cliente.actualizar_contenido(canal, "hola mundo");

    let doc = cliente.documentos.get(canal).unwrap();
    match &doc.contenido {
        Element::RedisString(s) => assert_eq!(s, "hola mundo"),
        _ => panic!("Contenido no es RedisString"),
    }
}

#[test]
fn test_actualizar_contenido_parcial() {
    let mut cliente = ClienteRedis::nuevo();
    let canal = "doc1";
    cliente.suscribirse_a_documento(canal);
    cliente.actualizar_contenido(canal, "hola mundo");
    cliente.actualizar_contenido_parcial(canal, 5, 10, "Rust");

    let doc = cliente.documentos.get(canal).unwrap();
    match &doc.contenido {
        Element::RedisString(s) => assert_eq!(s, "hola Rust"),
        _ => panic!("Contenido no es RedisString"),
    }
}

#[test]
fn test_agregar_usuario() {
    let mut cliente = ClienteRedis::nuevo();
    let canal = "doc1";
    cliente.suscribirse_a_documento(canal);
    cliente.agregar_usuario(canal, "user1");

    let doc = cliente.documentos.get(canal).unwrap();
    assert!(doc.usuarios.contains("user1"));
}
