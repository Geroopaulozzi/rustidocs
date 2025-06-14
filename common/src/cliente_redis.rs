use std::collections::{HashMap, HashSet};
use std::io::Result;
use std::time::SystemTime;
use std::net::TcpStream;
use std::sync::{Mutex, Arc};


#[derive(Clone)]
pub struct ClienteRedis {
    pub documentos: HashMap<String, Documento>,      // canal/documento → contenido y usuarios
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,      // nodo_id → conexión TCP (simulada por ahora)
}
#[derive(Clone)]
pub struct Documento {
    pub nombre: String,              // nombre del documento (ej: "doc1")
    pub contenido: ContenidoDocumento,  // contenido del documento (texto, planilla, etc.)
    pub usuarios: HashSet<String>,   // usuarios conectados
    pub ultima_actualizacion: SystemTime,
}
#[derive(Clone)]
pub enum ContenidoDocumento {
    Texto(String),
    Planilla(Vec<Vec<String>>), // En el futuro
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

    pub fn suscribirse_a_documento(&mut self, canal: &str) {
        self.documentos
            .entry(canal.to_string())
            .or_insert_with(|| Documento::nuevo(canal));
    }

    pub fn publicar(&self, canal: &str, mensaje: &str) -> Result<()> {
        println!("[PUBLICAR] Canal: {}, Mensaje: {}", canal, mensaje);
        Ok(())
    }

    pub fn manejar_mensaje(&mut self, canal: &str, mensaje: &str) {
        if mensaje.starts_with("JOIN|") {
            let usuario = mensaje.trim_start_matches("JOIN|");
            self.agregar_usuario(canal, usuario);
        } else if mensaje.starts_with("EDIT|") {
            let nuevo = mensaje.trim_start_matches("EDIT|");
            self.actualizar_contenido(canal, nuevo);
        } else if mensaje.starts_with("STATE|") {
            println!("[INFO] Estado recibido por {}: {}", canal, mensaje);
        }
    }

    pub fn actualizar_contenido(&mut self, canal: &str, nuevo_contenido: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.actualizar_contenido(nuevo_contenido);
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
}

impl Documento {
    pub fn nuevo(nombre: &str) -> Self {
        Self {
            nombre: nombre.to_string(),
            contenido: ContenidoDocumento::Texto(String::new()),
            usuarios: HashSet::new(),
            ultima_actualizacion: SystemTime::now(),
        }
    }

    pub fn actualizar_contenido(&mut self, nuevo: &str) {
        self.contenido = ContenidoDocumento::Texto(nuevo.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }

    pub fn agregar_usuario(&mut self, usuario: &str) {
        self.usuarios.insert(usuario.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }
}
