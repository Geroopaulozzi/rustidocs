use crate::element::Element;
use crate::parser::{element_to_string_comando, parse_element, extraer_canal_y_mensaje_pubsub};
use crate::serializer::serialize_element;
use std::collections::HashMap;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use crate::errors::Error;
use crate::conexion_nodo::ConexionNodo;
use crate::documento::Documento;
use crate::documento::actualizar_string;
use crate::documento::actualizar_lista;
use crate::mensaje::MensajeRecibido;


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

    /// Cierra la conexión actual si existe, limpiando el nodo activo.
    /// Esto detiene el hilo de escucha porque al cerrar el stream_pubsub,
    /// el hilo terminará automáticamente.
    fn cerrar_conexion_actual(&mut self) {
        if let Some(nodo_arc) = &self.nodo_actual {
            if let Ok(mut nodo) = nodo_arc.lock() {
                self.log("Cerrando conexión actual antes de conectarse a un nuevo nodo");
                nodo.stream_comandos = None;
                nodo.stream_pubsub = None;
            }
        }
        self.nodo_actual = None;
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
        self.log(&format!("Intentando conectar al nodo {}", direccion));

        // 1) Verificar y cerrar conexión previa si existe
        self.cerrar_conexion_actual();

        // 2) Crear nuevo nodo (abre los streams)
        let mut nodo = ConexionNodo::nuevo(direccion).map_err(|e| {
            self.log(&format!("Error al crear ConexionNodo para {}: {:?}", direccion, e));
            Error::ConnectionLost
        })?;

        // 3) Handshake en stream de comandos
        if let Some(stream_comandos) = nodo.stream_comandos.as_mut() {
            self.log(&format!("Realizando handshake en stream_comandos a {}", direccion));
            self.handshake(stream_comandos)?;
        } else {
            self.log("Stream de comandos no disponible después de crear el nodo");
            return Err(Error::ConnectionLost);
        }

        // 4) Handshake en stream de pubsub
        if let Some(stream_pubsub) = nodo.stream_pubsub.as_mut() {
            self.log(&format!("Realizando handshake en stream_pubsub a {}", direccion));
            self.handshake(stream_pubsub)?;
        } else {
            self.log("Stream de pubsub no disponible después de crear el nodo");
            return Err(Error::ConnectionLost);
        }

        // 5) Guardar el nodo como activo
        let arc_nodo = Arc::new(Mutex::new(nodo));
        self.nodos.insert(direccion.to_string(), Arc::clone(&arc_nodo));
        self.nodo_actual = Some(arc_nodo);

        self.log(&format!("Conectado y autenticado en nodo {}", direccion));

        // 6) Lanzar hilo de escucha global automáticamente
        let cliente_arc = Arc::new(Mutex::new(self.clone()));
        let direccion_clone = direccion.to_string();
        if let Err(e) = std::thread::Builder::new()
            .name(format!("escucha-{}", direccion))
            .spawn(move || {
                ClienteRedis::lanzar_hilo_escucha_global(cliente_arc, direccion_clone);
            }) 
        {
            self.log(&format!("Error al lanzar hilo de escucha global: {}", e));
            return Err(Error::ThreadLaunchFailed);
        }

        Ok(())
    }

    fn lanzar_hilo_escucha_global(cliente: Arc<Mutex<ClienteRedis>>, direccion: String) {
        std::thread::spawn(move || {
            println!("[THREAD] 🛰️ Hilo de escucha global iniciado para nodo '{}'", direccion);

            // 🔓 Paso 1: obtener stream_pubsub una sola vez, liberando el lock rápido
            let pubsub = {
                let cliente_guard = match cliente.lock() {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("[ERROR] No se pudo lockear cliente '{}': {}", direccion, e);
                        return;
                    }
                };

                let nodo = match &cliente_guard.nodo_actual {
                    Some(n) => n.clone(),
                    None => {
                        eprintln!("[ERROR] No hay nodo_actual en '{}'", direccion);
                        return;
                    }
                };

                let mut nodo_guard = match nodo.lock() {
                    Ok(n) => n,
                    Err(e) => {
                        eprintln!("[ERROR] No se pudo lockear nodo '{}': {}", direccion, e);
                        return;
                    }
                };

                match nodo_guard.stream_pubsub.as_mut() {
                    Some(s) => s.try_clone().ok(), // Clonar el stream para usar sin sostener locks
                    None => {
                        eprintln!("[ERROR] stream_pubsub no disponible en '{}'", direccion);
                        return;
                    }
                }
            };

            let mut pubsub = match pubsub {
                Some(s) => s,
                None => {
                    eprintln!("[ERROR] No se pudo clonar stream_pubsub en '{}'", direccion);
                    return;
                }
            };

            // 🔄 Paso 2: bucle de lectura sin lock sobre ClienteRedis
            let mut buf = Vec::new();
            loop {
                let mut temp_buf = [0u8; 1024];
                match pubsub.read(&mut temp_buf) {
                    Ok(0) => {
                        eprintln!("[Microservicio] Conexión cerrada en '{}'", direccion);
                        break;
                    }
                    Ok(n) => {
                        buf.extend_from_slice(&temp_buf[..n]);
                        match parse_element(&mut buf) {
                            Ok(Some(msg)) => {
                                println!("[DEBUG] 📥 Mensaje recibido en hilo escucha '{}': {:?}", direccion, msg);
                                if let Ok(mut cliente_guard) = cliente.lock() {
                                    cliente_guard.procesar_mensaje_pubsub(&direccion, &msg);
                                } else {
                                    eprintln!("[ERROR] No se pudo lockear cliente al procesar mensaje en '{}'", direccion);
                                    break;
                                }
                            }
                            Ok(None) => { /* Mensaje incompleto, seguir leyendo */ }
                            Err(e) => {
                                eprintln!("[Microservicio] Error parseando mensaje en '{}': {}", direccion, e);
                                break;
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[Microservicio] Error leyendo del stream en '{}': {}", direccion, e);
                        break;
                    }
                }
            }

            eprintln!("[INFO] 🔚 Hilo de escucha global finalizado para '{}'", direccion);
        });
    }

    /// Procesa un mensaje RESP recibido desde el hilo de escucha Pub/Sub.
    /// Extrae el canal y el contenido, y delega a interpretar_mensaje().
    pub fn procesar_mensaje_pubsub(&mut self, direccion: &str, mensaje: &Element) {
        if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(mensaje) {
            if payload.starts_with("unsubscribe") {
                self.log(&format!("[INFO] UNSUBSCRIBE confirmado para '{}'", canal));
                return;
            }
            self.interpretar_mensaje(&canal, &payload);
        } else {
            eprintln!("[WARN] ❗ No se pudo parsear mensaje PubSub en nodo '{}': {:?}", direccion, mensaje);
        }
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
    pub fn enviar_elemento_en_stream(&self, stream: &mut TcpStream, elemento: &Element) -> Option<Element> {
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
                self.log(&format!("Error al parsear respuesta en stream personalizado: {}", e));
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
                    actualizar_string(actual, canal, inicio, fin, nuevo);
                    doc.ultima_actualizacion = SystemTime::now();
                }
                Element::List(primary_list) => {
                    actualizar_lista(primary_list, canal, inicio, fin, nuevo);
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

    pub fn publicar_mensaje(&mut self, canal: &str, mensaje: &str) -> Result<(), Error> {
        let comando = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(canal.into()),
            Element::RedisString(mensaje.into()),
        ]);

        if let Some(resp) = self.enviar_elemento(&comando) {
            self.log(&format!("[TRACE] Respuesta al PUBLISH: {:?}", resp));
            Ok(())
        } else {
            self.log(&format!("[ERROR] Falló el PUBLISH en canal '{}'", canal));
            Err(Error::ConnectionLost)
        }
    }

    /// Envia SUBSCRIBE usando el nodo_actual del cliente.
    /// Devuelve Ok si se pudo enviar correctamente, o un Error si falla.
    pub fn suscribirse_a_canal(&mut self, canal: &str) -> Result<(), Error> {
        self.log(&format!("[TRACE] Enviando SUBSCRIBE para '{}'", canal));

        let nodo = self.nodo_actual.as_ref()
            .ok_or_else(|| {
                self.log("No hay nodo_actual configurado al suscribirse");
                Error::ConnectionLost
            })?;

        let mut nodo_lock = nodo.lock()
            .map_err(|e| {
                self.log(&format!("No se pudo lockear nodo_actual: {}", e));
                Error::ConnectionLost
            })?;

        let stream = nodo_lock.stream_pubsub.as_mut()
            .ok_or_else(|| {
                self.log("No hay stream_pubsub disponible en nodo_actual");
                Error::ConnectionLost
            })?;

        let comando = Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString(canal.to_string()),
        ]);

        if self.enviar_elemento_en_stream(stream, &comando).is_some() {
            self.log(&format!("[TRACE] SUBSCRIBE enviado para '{}'", canal));
            Ok(())
        } else {
            self.log(&format!("[ERROR] Falló el envío del SUBSCRIBE para '{}'", canal));
            Err(Error::ConnectionLost)
        }
    }
    /// Cierra el documento localmente:
    /// - Envía un mensaje LEAVE a otros usuarios.
    /// - Envía UNSUBSCRIBE para dejar de escuchar el canal en el servidor.
    /// - Elimina el documento de los registros locales.
    pub fn cerrar_documento(&mut self, nombre: &str) {
        if let Some(_doc) = self.documentos.get(nombre) {
            // 1) Avisar a otros usuarios que abandonamos el documento
            let mensaje_leave = format!("LEAVE|{}", self.id);
            self.publicar_mensaje(nombre, &mensaje_leave);

            // 2) Cancelar la suscripción al canal
            self.desuscribirse_de_canal(nombre);

            // 3) Eliminar el documento de los registros locales
            self.documentos.remove(nombre);

            self.log(&format!("[INFO] Documento '{}' cerrado correctamente", nombre));
        } else {
            self.log(&format!("[WARN] Intento de cerrar documento no abierto: '{}'", nombre));
        }
    }

    /// Envía el comando UNSUBSCRIBE por el stream de Pub/Sub para dejar de escuchar un canal.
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
                self.log(&format!("UNSUBSCRIBE enviado para '{}', respuesta: {:?}", canal, resp));
            }
            None => {
                self.log(&format!("[ERROR] No se pudo enviar UNSUBSCRIBE para '{}'", canal));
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

    /// Crea un nuevo documento de texto en Redis y se suscribe al canal correspondiente.
    /// Publica mensajes NUEVO| y JOIN| para notificar la creación del documento.
    ///
    /// # Retorna
    /// - Ok(()) si todo sale bien.
    /// - Err(String) con un mensaje de error, si algo falla.
    pub fn crear_documento_texto(&mut self, nombre: &str) -> Result<(), String> {
        let comando = Element::List(vec![
            Element::RedisString("SET".into()),
            Element::RedisString(nombre.into()),
            Element::RedisString("".into()),
        ]);

        let respuesta = self.enviar_elemento(&comando)
            .ok_or_else(|| "No se recibió respuesta al comando SET".to_string())?;

        if !matches!(respuesta, Element::RedisString(_)) {
            return Err(format!("Respuesta inesperada al crear documento: {:?}", respuesta));
        }
        
        // Registrar el documento en memoria local
        self.suscribirse_a_documento(nombre);
        
        // Suscribirse al canal del documento usando nodo_actual directamente
        self.suscribirse_a_canal(nombre)
            .map_err(|e| format!("Falló la suscripción al canal '{}': {:?}", nombre, e))?;




        // Clonar id fuera del lock para usar después
        let id_local = self.id.clone();

        /// Lee un mensaje RESP desde el stream de Pub/Sub.
        /// Devuelve un Element parseado o un error.
        // Publicar mensaje NUEVO sin sostener locks prolongados
        let nuevo_msg = format!("NUEVO|{}", nombre);
        if let Err(e) = self.publicar_mensaje("canal_control", &nuevo_msg) {
            self.log(&format!("[ERROR] No se pudo publicar NUEVO: {:?}", e));
            // No retornamos Err aquí porque tal vez igual queremos continuar con el JOIN
        }

        // Pequeño delay opcional para que el microservicio procese el NUEVO antes del JOIN
        std::thread::sleep(std::time::Duration::from_millis(100));

        // Publicar mensaje JOIN (el microservicio ya debería estar suscripto al canal)
        let join_msg = format!("JOIN|{}", id_local);
        if let Err(e) = self.publicar_mensaje(nombre, &join_msg) {
            self.log(&format!("[ERROR] No se pudo publicar JOIN: {:?}", e));
        }

        Ok(())
    }

    pub fn leer_mensaje(stream: &mut TcpStream) -> Result<Element, std::io::Error> {
        let mut buffer = [0u8; 2048];
        let n = stream.read(&mut buffer)?;

        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "Conexión cerrada por el servidor",
            ));
        }

        let mut datos = buffer[..n].to_vec();
        match parse_element(&mut datos) {
            Ok(Some(elem)) => Ok(elem),
            Ok(None) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "No se pudo parsear un Element válido",
            )),
            Err(e) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Error parseando RESP: {}", e),
            )),
        }
    }

    pub fn suscribirse_a_documento(&mut self, canal: &str) {
        if !self.documentos.contains_key(canal) {
            self.documentos
                .insert(canal.to_string(), Documento::nuevo(canal));
        }
    }

    pub fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        if let Some(msg) = MensajeRecibido::parsear(mensaje, &self.id) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    self.manejar_join(canal, &usuario);
                }
                MensajeRecibido::Edit { inicio, fin, contenido } => {
                    self.manejar_edit(canal, inicio, fin, &contenido);
                }
                MensajeRecibido::State { contenido, usuarios } => {
                    self.manejar_state(canal, &contenido, usuarios);
                }
                MensajeRecibido::Leave { usuario } => {
                    self.manejar_leave(canal, &usuario);
                }
                MensajeRecibido::Nuevo { .. } => {}
            }
        } else {
            println!("[DEBUG] Mensaje no reconocido o ignorado: '{}'", mensaje);
        }
    }
    
    fn manejar_join(&mut self, canal: &str, usuario: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.agregar_usuario(usuario);
            println!("[DEBUG] Usuario '{}' agregado al documento '{}'", usuario, canal);
        } else {
            eprintln!("[ADVERTENCIA] JOIN recibido pero no existe el documento '{}'", canal);
        }
    }

    fn manejar_edit(&mut self, canal: &str, inicio: usize, fin: usize, contenido: &str) {
        println!(
            "[DEBUG] EDIT recibido para '{}', reemplazando {}..{} con '{}'",
            canal, inicio, fin, contenido
        );
        self.actualizar_contenido_parcial(canal, inicio, fin, contenido);
    }

    fn manejar_state(&mut self, canal: &str, contenido: &str, usuarios: Vec<String>) {
        // Primer préstamo: obtener doc para inspección
        let es_vacio = if let Some(doc) = self.documentos.get(canal) {
            match &doc.contenido {
                Element::RedisString(s) => s.is_empty(),
                Element::List(list) => list.is_empty(),
                _ => true,
            }
        } else {
            eprintln!("[ADVERTENCIA] STATE recibido pero no existe el documento '{}'", canal);
            return;
        };

        if es_vacio {
            // Ahora que el préstamo anterior terminó, podemos mutar self de nuevo:
            self.actualizar_contenido(canal, contenido);

            if let Some(doc) = self.documentos.get_mut(canal) {
                doc.usuarios = usuarios.into_iter().collect();
            }
            println!("[DEBUG] STATE aplicado en documento vacío '{}'", canal);
        } else {
            println!("[DEBUG] STATE ignorado: documento '{}' ya tiene contenido", canal);
        }
    }

    fn manejar_leave(&mut self, canal: &str, usuario: &str) {
        if let Some(doc) = self.documentos.get_mut(canal) {
            doc.usuarios.remove(usuario);
            println!("[DEBUG] Usuario '{}' removido del documento '{}'", usuario, canal);
        } else {
            eprintln!("[ADVERTENCIA] LEAVE recibido pero no existe el documento '{}'", canal);
        }
    }

}