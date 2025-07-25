use crate::conexion_nodo::ConexionNodo;
use crate::documento::{Documento, TipoDocumento};
use crate::element::Element;
use crate::errors::Error;
use crate::mensaje::MensajeRecibido;
use crate::parser::{element_to_string_comando, extraer_canal_y_mensaje_pubsub, parse_element};
use crate::serializer::serialize_element;
use std::collections::HashMap;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub enum MensajeControl {
    Stop,
}

/// Cliente que interactúa con nodos Redis dentro del cluster simulado.
///
/// Permite enviar comandos, publicar y suscribirse a canales Pub/Sub, gestionar documentos
/// colaborativos y manejar la lógica de conexión con nodos, incluyendo redirección `-MOVED`.
pub struct ClienteRedis {
    pub id: String,
    pub user: Option<String>,
    pub password: Option<String>,

    /// Documento abierto que se actualiza desde UI y desde hilo de escucha
    pub documento_actual: Arc<Mutex<Option<Documento>>>,

    /// Logs de consola
    pub log_consola: Arc<Mutex<Vec<String>>>,

    /// Conexiones a nodos (generalmente no se tocan en paralelo)
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,

    /// Nodo activo actual; lock si querés soportar MOVED o reconexiones
    pub nodo_actual: Option<Arc<Mutex<ConexionNodo>>>,

    pub hilo_escucha: Option<std::thread::JoinHandle<()>>,

    pub tx_control: Option<std::sync::mpsc::Sender<MensajeControl>>,
}

impl ClienteRedis {
    pub fn nuevo() -> Self {
        let id = Self::generar_id();
        Self {
            id,
            documento_actual: Arc::new(Mutex::new(None)),
            nodos: HashMap::new(),
            nodo_actual: None,
            user: Some("camel_case".to_string()),
            password: Some("camel_case".to_string()),
            log_consola: Arc::new(Mutex::new(vec![])),
            hilo_escucha: None,
            tx_control: None,
        }
    }

    fn generar_id() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("cliente-{}", nanos)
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

        self.cerrar_conexion_actual();

        let mut nodo = ConexionNodo::nuevo(direccion).map_err(|e| {
            self.log(&format!(
                "Error al crear ConexionNodo para {}: {:?}",
                direccion, e
            ));
            Error::ConnectionLost
        })?;

        if let Some(stream_comandos) = nodo.stream_comandos.as_mut() {
            self.log(&format!(
                "Realizando handshake en stream_comandos a {}",
                direccion
            ));
            self.handshake(stream_comandos)?;
        } else {
            self.log("Stream de comandos no disponible después de crear el nodo");
            return Err(Error::ConnectionLost);
        }

        if let Some(stream_pubsub) = nodo.stream_pubsub.as_mut() {
            self.log(&format!(
                "Realizando handshake en stream_pubsub a {}",
                direccion
            ));
            self.handshake(stream_pubsub)?;
        } else {
            self.log("Stream de pubsub no disponible después de crear el nodo");
            return Err(Error::ConnectionLost);
        }

        let arc_nodo = Arc::new(Mutex::new(nodo));
        self.nodos
            .insert(direccion.to_string(), Arc::clone(&arc_nodo));
        self.nodo_actual = Some(Arc::clone(&arc_nodo));

        self.log(&format!("Conectado y autenticado en nodo {}", direccion));
        Ok(())
    }

    pub fn lanzar_hilo_escucha_global(
        propio_id: String,
        documento: Arc<Mutex<Option<Documento>>>,
        log: Arc<Mutex<Vec<String>>>,
        nodo: Arc<Mutex<ConexionNodo>>,
        direccion: String,
        rx_control: Receiver<MensajeControl>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            println!(
                "[THREAD] 🛰️ Hilo de escucha global iniciado para nodo '{}'",
                direccion
            );

            let pubsub = {
                match nodo.lock() {
                    Ok(mut nodo_guard) => match nodo_guard.stream_pubsub.as_mut() {
                        Some(s) => match s.try_clone() {
                            Ok(cloned) => Some(cloned),
                            Err(e) => {
                                eprintln!(
                                    "[ERROR] No se pudo clonar stream_pubsub en '{}': {}",
                                    direccion, e
                                );
                                None
                            }
                        },
                        None => {
                            eprintln!("[ERROR] stream_pubsub no disponible en '{}'", direccion);
                            None
                        }
                    },
                    Err(e) => {
                        eprintln!("[ERROR] No se pudo lockear nodo '{}': {}", direccion, e);
                        None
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

            let canal = {
                match documento.lock() {
                    Ok(doc_guard) => match &*doc_guard {
                        Some(doc) => doc.nombre.clone(),
                        None => {
                            eprintln!(
                                "[ERROR] No hay documento abierto al iniciar hilo en '{}'",
                                direccion
                            );
                            return;
                        }
                    },
                    Err(e) => {
                        eprintln!(
                            "[ERROR] No se pudo lockear documento al iniciar hilo en '{}': {}",
                            direccion, e
                        );
                        return;
                    }
                }
            };

            if let Err(e) = Self::escribir_subscribe(&mut pubsub, &canal) {
                eprintln!(
                    "[ERROR] Falló enviar SUBSCRIBE al canal '{}' en '{}': {}",
                    canal, direccion, e
                );
                return;
            }
            println!(
                "[THREAD] ✅ SUBSCRIBE enviado a canal '{}' en '{}'",
                canal, direccion
            );

            let mut buf = Vec::new();
            loop {
                match rx_control.try_recv() {
                    Ok(MensajeControl::Stop) => {
                        println!(
                            "[THREAD] Recibido Stop en '{}', enviando UNSUBSCRIBE y cerrando hilo",
                            direccion
                        );
                        if let Err(e) = Self::escribir_unsubscribe(&mut pubsub, &canal) {
                            eprintln!(
                                "[ERROR] Falló enviar UNSUBSCRIBE al canal '{}' en '{}': {}",
                                canal, direccion, e
                            );
                        }
                        break;
                    }
                    Err(mpsc::TryRecvError::Empty) => { /* Nada recibido, seguir leyendo */ }
                    Err(mpsc::TryRecvError::Disconnected) => {
                        eprintln!(
                            "[THREAD] 🛑 Canal de control desconectado en '{}', cerrando hilo",
                            direccion
                        );
                        break;
                    }
                }

                // 🔄 Leer mensajes del stream (bloqueante)
                let mut temp_buf = [0u8; 1024];
                match pubsub.read(&mut temp_buf) {
                    Ok(0) => {
                        eprintln!("[INFO] Conexión cerrada en '{}'", direccion);
                        break;
                    }
                    Ok(n) => {
                        buf.extend_from_slice(&temp_buf[..n]);
                        match parse_element(&mut buf) {
                            Ok(Some(msg)) => {
                                println!(
                                    "[DEBUG] 📥 Mensaje recibido en hilo escucha '{}': {:?}",
                                    direccion, msg
                                );

                                // Detectar confirmación SUBSCRIBE para publicar JOIN
                                if let Element::List(elements) = &msg {
                                    if !elements.is_empty() {
                                        if let Element::RedisString(cmd) = &elements[0] {
                                            if cmd.to_lowercase() == "subscribe" {
                                                println!(
                                                    "[THREAD] 🟢 Confirmación SUBSCRIBE recibida en canal '{}' de '{}', enviando JOIN...",
                                                    canal, direccion
                                                );
                                                let join_msg = format!("JOIN|{}", propio_id);
                                                if let Err(e) = Self::publicar_mensaje_estatico(
                                                    &nodo, &log, &canal, &join_msg,
                                                ) {
                                                    eprintln!(
                                                        "[ERROR] No se pudo publicar JOIN tras SUBSCRIBE en '{}': {}",
                                                        direccion, e
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }

                                Self::procesar_mensaje_pubsub(
                                    &documento, &log, &direccion, &msg, &propio_id,
                                );
                            }
                            Ok(None) => { /* mensaje incompleto, seguir leyendo */ }
                            Err(e) => {
                                eprintln!(
                                    "[ERROR] Error parseando mensaje en '{}': {}",
                                    direccion, e
                                );
                                break;
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[ERROR] Error leyendo del stream en '{}': {}", direccion, e);
                        break;
                    }
                }
            }

            eprintln!(
                "[INFO] 🔚 Hilo de escucha global finalizado para '{}'",
                direccion
            );
        })
    }

    pub fn escribir_subscribe(stream: &mut TcpStream, canal: &str) -> std::io::Result<()> {
        let comando = Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString(canal.into()),
        ]);
        let bytes = serialize_element(&comando);
        stream.write_all(bytes.as_bytes())?;
        stream.flush()?;
        Ok(())
    }

    pub fn escribir_unsubscribe(stream: &mut TcpStream, canal: &str) -> std::io::Result<()> {
        let comando = Element::List(vec![
            Element::RedisString("UNSUBSCRIBE".into()),
            Element::RedisString(canal.into()),
        ]);
        let bytes = serialize_element(&comando);
        stream.write_all(bytes.as_bytes())?;
        stream.flush()?;
        Ok(())
    }

    /// Procesa un mensaje RESP recibido desde el hilo de escucha Pub/Sub.
    /// Extrae el canal y el contenido, y delega a interpretar_mensaje().
    pub fn procesar_mensaje_pubsub(
        documento: &Arc<Mutex<Option<Documento>>>,
        log: &Arc<Mutex<Vec<String>>>,
        direccion: &str,
        mensaje: &Element,
        propio_id: &str,
    ) {
        // Desempaquetar listas anidadas: [ [ "unsubscribe", canal, count ] ] → [ "unsubscribe", canal, count ]
        let mensaje = match mensaje {
            Element::List(elems) if elems.len() == 1 => {
                if let Element::List(inner) = &elems[0] {
                    Element::List(inner.clone())
                } else {
                    mensaje.clone()
                }
            }
            _ => mensaje.clone(),
        };

        if let Element::List(elems) = &mensaje {
            if let Some(Element::RedisString(tipo)) = elems.first() {
                match tipo.as_str() {
                    "subscribe" | "unsubscribe" | "psubscribe" | "punsubscribe" => {
                        if let Ok(mut log_guard) = log.lock() {
                            log_guard.push(format!(
                                "[INFO] Mensaje de control PubSub recibido en '{}': {:?}",
                                direccion, mensaje
                            ));
                        }
                        return;
                    }
                    "message" => {
                        if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(&mensaje) {
                            Self::interpretar_mensaje(
                                documento, log, &canal, &payload, direccion, propio_id,
                            );
                        } else {
                            eprintln!(
                                "[WARN] ❗ No se pudo parsear mensaje 'message' en nodo '{}': {:?}",
                                direccion, mensaje
                            );
                        }
                        return;
                    }
                    _ => {
                        eprintln!(
                            "[WARN] ❗ Tipo de mensaje PubSub desconocido en nodo '{}': {:?}",
                            direccion, mensaje
                        );
                        return;
                    }
                }
            }
        }

        eprintln!(
            "[WARN] ❗ Mensaje PubSub con formato inesperado en nodo '{}': {:?}",
            direccion, mensaje
        );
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
        let mut stream_comandos = {
            let nodo = self.nodo_actual.as_ref()?.lock().ok()?;
            nodo.stream_comandos.as_ref()?.try_clone().ok()?
        };

        let data = serialize_element(elemento);
        if stream_comandos.write_all(data.as_bytes()).is_err() {
            self.log("Error al enviar el comando.");
            return None;
        }

        let mut buffer = [0u8; 1024];
        let n = match stream_comandos.read(&mut buffer) {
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
                    if self.conectar_a_nodo(nuevo_ip_port).is_ok() {
                        return self.enviar_elemento(elemento); // Reintentar
                    } else {
                        self.log("Falló la reconexión al nodo MOVED");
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

    pub fn publicar_mensaje(
        &mut self,
        log: &Arc<Mutex<Vec<String>>>,
        canal: &str,
        mensaje: &str,
    ) -> Result<(), Error> {
        let comando = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(canal.into()),
            Element::RedisString(mensaje.into()),
        ]);

        if let Some(resp) = self.enviar_elemento(&comando) {
            if let Ok(mut log_guard) = log.lock() {
                log_guard.push(format!("[TRACE] Respuesta al PUBLISH: {:?}", resp));
            }
            Ok(())
        } else {
            if let Ok(mut log_guard) = log.lock() {
                log_guard.push(format!("[ERROR] Falló el PUBLISH en canal '{}'", canal));
            }
            Err(Error::ConnectionLost)
        }
    }

    pub fn publicar_mensaje_estatico(
        nodo: &Arc<Mutex<ConexionNodo>>,
        log: &Arc<Mutex<Vec<String>>>,
        canal: &str,
        mensaje: &str,
    ) -> Result<(), Error> {
        let comando = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(canal.into()),
            Element::RedisString(mensaje.into()),
        ]);

        // Enviar el comando usando el nodo proporcionado
        let respuesta = {
            let mut nodo_guard = nodo.lock().map_err(|_| Error::ConnectionLost)?;

            let stream = nodo_guard
                .stream_comandos
                .as_mut()
                .ok_or(Error::ConnectionLost)?;

            let data = serialize_element(&comando);
            stream
                .write_all(data.as_bytes())
                .map_err(|_| Error::ConnectionLost)?;

            let mut buffer = [0u8; 1024];
            let n = stream
                .read(&mut buffer)
                .map_err(|_| Error::ConnectionLost)?;
            let mut datos = buffer[..n].to_vec();

            parse_element(&mut datos).map_err(|_| Error::ConnectionLost)?
        };

        if let Ok(mut log_guard) = log.lock() {
            log_guard.push(format!("[TRACE] Respuesta al PUBLISH: {:?}", respuesta));
        }

        Ok(())
    }

    /// Envia SUBSCRIBE usando el nodo_actual del cliente.
    /// Devuelve Ok si se pudo enviar correctamente, o un Error si falla.
    pub fn suscribirse_a_canal(&mut self, canal: &str) -> Result<(), Error> {
        self.log(&format!("[TRACE] Enviando SUBSCRIBE para '{}'", canal));

        let mut stream_clon = {
            let nodo = self.nodo_actual.as_ref().ok_or_else(|| {
                self.log("No hay nodo_actual configurado al suscribirse");
                Error::ConnectionLost
            })?;

            let mut nodo_lock = nodo.lock().map_err(|e| {
                self.log(&format!("No se pudo lockear nodo_actual: {}", e));
                Error::ConnectionLost
            })?;

            let stream = nodo_lock.stream_pubsub.as_mut().ok_or_else(|| {
                self.log("No hay stream_pubsub disponible en nodo_actual");
                Error::ConnectionLost
            })?;

            stream.try_clone().map_err(|e| {
                self.log(&format!("No se pudo clonar stream_pubsub: {}", e));
                Error::ConnectionLost
            })?
        };

        let comando = Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString(canal.to_string()),
        ]);

        if self
            .enviar_elemento_en_stream(&mut stream_clon, &comando)
            .is_some()
        {
            self.log(&format!("[TRACE] SUBSCRIBE enviado para '{}'", canal));
            Ok(())
        } else {
            self.log(&format!(
                "[ERROR] Falló el envío del SUBSCRIBE para '{}'",
                canal
            ));
            Err(Error::ConnectionLost)
        }
    }

    pub fn cerrar_documento(&mut self) {
        let nombre = match self.documento_actual.lock() {
            Ok(doc_guard) => match doc_guard.as_ref() {
                Some(doc) => doc.nombre.clone(),
                None => {
                    self.log("[WARN] Intento de cerrar documento pero no hay documento abierto");
                    return;
                }
            },
            Err(e) => {
                self.log(&format!(
                    "[ERROR] No se pudo lockear documento_actual: {}",
                    e
                ));
                return;
            }
        };

        // 🔄 1) Avisar a otros usuarios que abandonamos el documento (fuera del lock)
        let log_arc = Arc::clone(&self.log_consola);
        let mensaje_leave = format!("LEAVE|{}", self.id);
        if let Err(e) = self.publicar_mensaje(&log_arc, &nombre, &mensaje_leave) {
            self.log(&format!(
                "[ERROR] No se pudo enviar LEAVE al cerrar documento: {:?}",
                e
            ));
        }

        // 🔄 2) Mandar señal de cierre al hilo de escucha si existe
        if let Some(tx) = self.tx_control.take() {
            if let Err(e) = tx.send(MensajeControl::Stop) {
                self.log(&format!(
                    "[ERROR] No se pudo enviar Stop al hilo de escucha: {:?}",
                    e
                ));
            }
        } else {
            self.log("[WARN] No hay hilo de escucha activo al cerrar documento");
        }

        // 🔄 3) Esperar a que el hilo de escucha finalice
        //if let Some(handle) = self.hilo_escucha.take() {
        //  if let Err(e) = handle.join() {
        //    self.log(&format!("[ERROR] Error al esperar el hilo de escucha: {:?}", e));
        //}
        //}

        // 🔓 4) Limpiar el documento localmente (lock corto solo para limpiar)
        if let Ok(mut doc_guard) = self.documento_actual.lock() {
            *doc_guard = None;
        } else {
            self.log(
                "[ERROR] No se pudo lockear documento_actual para limpiar al cerrar documento",
            );
        }

        self.log(&format!(
            "[INFO] Documento '{}' cerrado correctamente",
            nombre
        ));
    }

    /// Envía el comando UNSUBSCRIBE por el stream de Pub/Sub para dejar de escuchar un canal.
    pub fn desuscribirse_de_canal(&mut self, canal: &str) {
        let stream_clon = {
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

            match nodo_lock.stream_pubsub.as_mut() {
                Some(s) => s.try_clone().ok(), // se recomienda que tu stream implemente Clone o TryClone
                None => {
                    self.log("No hay stream_pubsub disponible");
                    return;
                }
            }
        };

        // 🔓 lock liberado en este punto

        let Some(mut stream) = stream_clon else {
            self.log("No se pudo clonar el stream_pubsub");
            return;
        };

        let comando = Element::List(vec![
            Element::RedisString("UNSUBSCRIBE".into()),
            Element::RedisString(canal.to_string()),
        ]);

        match self.enviar_elemento_en_stream(&mut stream, &comando) {
            Some(resp) => {
                self.log(&format!(
                    "UNSUBSCRIBE enviado para '{}', respuesta: {:?}",
                    canal, resp
                ));
            }
            None => {
                self.log(&format!(
                    "[ERROR] No se pudo enviar UNSUBSCRIBE para '{}'",
                    canal
                ));
            }
        }
    }

    pub fn abrir_documento(&mut self, nombre: &str) -> Result<Option<Element>, String> {
        self.log(&format!("Abriendo documento '{}'", nombre));

        let comando = Element::List(vec![
            Element::RedisString("GET".to_string()),
            Element::RedisString(nombre.to_string()),
        ]);

        let respuesta = self.enviar_elemento(&comando);

        match respuesta {
            Some(Element::RedisString(contenido)) => {
                // Analizar el contenido: debe tener el formato "TIPO|contenido..."
                let (tipo_documento, contenido_limpio) =
                    if let Some((tipo_str, datos)) = contenido.split_once('|') {
                        let tipo_documento = match tipo_str.to_uppercase().as_str() {
                            "TEXTO" => TipoDocumento::Texto,
                            "PLANILLA" => TipoDocumento::Planilla,
                            _ => {
                                return Err(format!(
                                    "Tipo de documento desconocido al abrir '{}': '{}'",
                                    nombre, tipo_str
                                ));
                            }
                        };
                        (tipo_documento, datos)
                    } else {
                        return Err(format!(
                            "Contenido mal formado al abrir '{}': '{}'",
                            nombre, contenido
                        ));
                    };

                // Crear documento localmente con el tipo correcto y el contenido limpio
                {
                    let mut doc_guard = self
                        .documento_actual
                        .lock()
                        .map_err(|e| format!("No se pudo lockear documento_actual: {}", e))?;
                    let mut doc = Documento::nuevo(nombre, tipo_documento);

                    doc.actualizar_contenido(contenido_limpio);
                    *doc_guard = Some(doc);
                    println!(
                        "🔎 Documento '{}' registrado como documento activo de tipo {:?}",
                        nombre, tipo_documento
                    );
                }

                // Lanzar hilo de escucha para el documento
                let nodo = self
                    .nodo_actual
                    .as_ref()
                    .ok_or_else(|| "No hay nodo conectado al que suscribirse".to_string())?
                    .clone();

                let (tx, rx) = std::sync::mpsc::channel();

                let handle = ClienteRedis::lanzar_hilo_escucha_global(
                    self.id.clone(),
                    Arc::clone(&self.documento_actual),
                    Arc::clone(&self.log_consola),
                    nodo,
                    nombre.to_string(),
                    rx,
                );

                self.tx_control = Some(tx);
                self.hilo_escucha = Some(handle);

                // Devolver el contenido recibido original
                Ok(Some(Element::RedisString(contenido)))
            }
            Some(Element::ErrorType(err)) => Err(format!("Error: {}", err)),
            Some(_) => Ok(None), // Contenido inesperado
            None => Err("No se recibió respuesta del nodo".to_string()),
        }
    }

    pub fn obtener_contenido_documento(&self) -> String {
        if let Ok(doc_guard) = self.documento_actual.lock() {
            if let Some(doc) = doc_guard.as_ref() {
                return doc.obtener_contenido_como_string();
            }
        }
        String::new()
    }
    /// Crea un nuevo documento de texto en Redis y se suscribe al canal correspondiente.
    /// Publica mensajes NUEVO| y JOIN| para notificar la creación del documento.
    ///
    /// # Retorna
    /// - Ok(()) si todo sale bien.
    /// - Err(String) con un mensaje de error, si algo falla.
    pub fn crear_documento(
        &mut self,
        nombre: &str,
        tipo_documento: TipoDocumento, // ahora recibe el tipo
    ) -> Result<(), String> {
        self.log(&format!(
            "Creando documento '{}' de tipo {:?}",
            nombre, tipo_documento
        ));

        let tipo_str = match tipo_documento {
            TipoDocumento::Texto => "TEXTO",
            TipoDocumento::Planilla => "PLANILLA",
        };

        // El contenido inicial: prefijo de tipo + contenido vacío
        let contenido_inicial = format!("{}|", tipo_str);

        // SET con el contenido inicial etiquetado
        let comando = Element::List(vec![
            Element::RedisString("SET".into()),
            Element::RedisString(nombre.into()),
            Element::RedisString(contenido_inicial),
        ]);

        let respuesta = self
            .enviar_elemento(&comando)
            .ok_or_else(|| "No se recibió respuesta al comando SET".to_string())?;
        if !matches!(respuesta, Element::RedisString(_)) {
            return Err(format!(
                "Respuesta inesperada al crear documento: {:?}",
                respuesta
            ));
        }

        // Crear documento localmente con el tipo correcto
        {
            let mut doc_guard = self
                .documento_actual
                .lock()
                .map_err(|e| format!("Lock documento falló: {}", e))?;
            *doc_guard = Some(Documento::nuevo(nombre, tipo_documento));
        }

        // Enviar mensaje NUEVO al canal de control, con tipo incluido
        let nuevo_msg = format!("NUEVO|{}|{}", nombre, tipo_str);
        let log_arc = Arc::clone(&self.log_consola);
        if let Err(e) = self.publicar_mensaje(&log_arc, "canal_control", &nuevo_msg) {
            if let Ok(mut log_guard) = self.log_consola.lock() {
                log_guard.push(format!("[ERROR] No se pudo publicar NUEVO: {:?}", e));
            }
        }

        // Lanzar hilo de escucha y enviar JOIN como siempre
        let nodo = self
            .nodo_actual
            .as_ref()
            .ok_or_else(|| "No hay nodo conectado al que suscribirse".to_string())?
            .clone();

        let (tx, rx) = std::sync::mpsc::channel();

        let handle = ClienteRedis::lanzar_hilo_escucha_global(
            self.id.clone(),
            Arc::clone(&self.documento_actual),
            Arc::clone(&self.log_consola),
            nodo,
            nombre.to_string(),
            rx,
        );
        self.tx_control = Some(tx);
        self.hilo_escucha = Some(handle);

        if let Ok(mut log_guard) = self.log_consola.lock() {
            log_guard.push(format!(
                "[INFO] Documento '{}' creado, suscrito y JOIN enviado",
                nombre
            ));
        }
        Ok(())
    }

    pub fn actualizar_contenido_parcial(
        &mut self,
        inicio: usize,
        fin: usize,
        nuevo: &str,
    ) -> Result<(), String> {
        let mut doc_guard = self
            .documento_actual
            .lock()
            .map_err(|e| format!("No se pudo lockear documento_actual: {}", e))?;
        if let Some(doc) = doc_guard.as_mut() {
            doc.actualizar_contenido_parcial(inicio, fin, nuevo)
        } else {
            Err("No hay documento abierto para actualizar contenido parcial.".into())
        }
    }

    pub fn interpretar_mensaje(
        documento: &Arc<Mutex<Option<Documento>>>,
        log: &Arc<Mutex<Vec<String>>>,
        canal: &str,
        mensaje: &str,
        direccion: &str,
        propio_id: &str,
    ) {
        if let Some(msg) = MensajeRecibido::parsear(mensaje, "TODO_ID") {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    Self::manejar_join(log, documento, &usuario, direccion);
                }
                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                    usuario,
                } => {
                    Self::manejar_edit(
                        documento, log, canal, inicio, fin, &contenido, &usuario, direccion,
                        propio_id,
                    );
                }
                MensajeRecibido::State {
                    contenido,
                    usuarios,
                    tipo_documento,
                } => {
                    Self::manejar_state(
                        documento,
                        log,
                        canal,
                        &contenido,
                        usuarios,
                        tipo_documento,
                        direccion,
                    );
                }
                MensajeRecibido::Leave { usuario } => {
                    Self::manejar_leave(log, documento, canal, &usuario, direccion);
                }
                MensajeRecibido::Nuevo { .. } => {
                    if let Ok(mut log_guard) = log.lock() {
                        log_guard.push(format!(
                            "[INFO] [{}] Nuevo documento anunciado en canal '{}'",
                            direccion, canal
                        ));
                    }
                }
            }
        } else {
            eprintln!(
                "[DEBUG] Mensaje no reconocido o ignorado en '{}': '{}'",
                direccion, mensaje
            );
        }
    }

    fn manejar_join(
        log: &Arc<Mutex<Vec<String>>>,
        documento: &Arc<Mutex<Option<Documento>>>,
        usuario: &str,
        direccion: &str,
    ) {
        if let Ok(mut doc_guard) = documento.lock() {
            if let Some(doc) = doc_guard.as_mut() {
                doc.usuarios.insert(usuario.to_string());

                if let Ok(mut log_guard) = log.lock() {
                    log_guard.push(format!(
                        "[JOIN] [{}:{}] Usuario '{}' agregado",
                        direccion, doc.nombre, usuario
                    ));
                }

                println!(
                    "[DEBUG] Usuario '{}' agregado al documento '{}'",
                    usuario, doc.nombre
                );
            } else {
                eprintln!(
                    "[WARN] JOIN recibido pero no hay documento abierto en '{}'",
                    direccion
                );
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{}'", direccion);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn manejar_edit(
        documento: &Arc<Mutex<Option<Documento>>>,
        log: &Arc<Mutex<Vec<String>>>,
        canal: &str,
        inicio: usize,
        fin: usize,
        contenido: &str,
        usuario: &str,
        direccion: &str,
        propio_id: &str,
    ) {
        println!(
            "[DEBUG] EDIT recibido para '{}', reemplazando {}..{} con '{}'",
            canal, inicio, fin, contenido
        );
        if usuario == propio_id {
            // Ignorar edit propio para evitar duplicación
            println!("[DEBUG] Ignorando EDIT propio recibido en '{}'", canal);
            return;
        }

        if let Ok(mut doc_guard) = documento.lock() {
            if let Some(doc) = doc_guard.as_mut() {
                if let Err(e) = doc.actualizar_contenido_parcial(inicio, fin, contenido) {
                    eprintln!(
                        "[ERROR] Falló actualizar contenido parcial en '{}': {}",
                        direccion, e
                    );
                } else if let Ok(mut log_guard) = log.lock() {
                    log_guard.push(format!(
                        "[EDIT] [{}:{}] {}..{} -> '{}'",
                        direccion, canal, inicio, fin, contenido
                    ));
                }
            } else {
                eprintln!(
                    "[WARN] EDIT recibido pero no hay documento abierto en '{}'",
                    direccion
                );
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{}'", direccion);
        }
    }

    fn manejar_state(
        documento: &Arc<Mutex<Option<Documento>>>,
        log: &Arc<Mutex<Vec<String>>>,
        canal: &str,
        contenido: &str,
        usuarios: Vec<String>,
        tipo_documento: TipoDocumento,
        direccion: &str,
    ) {
        if let Ok(mut doc_guard) = documento.lock() {
            if let Some(doc) = doc_guard.as_mut() {
                let es_vacio = doc.esta_vacio();
                if es_vacio {
                    doc.tipo_documento = tipo_documento;
                    doc.actualizar_contenido(contenido);
                    doc.usuarios = usuarios.into_iter().collect();

                    if let Ok(mut log_guard) = log.lock() {
                        log_guard.push(format!(
                            "[STATE] [{}:{}] Documento sincronizado con contenido y usuarios",
                            direccion, canal
                        ));
                    }
                    println!(
                        "[DEBUG] STATE aplicado en documento '{}' como tipo {:?}",
                        canal, tipo_documento
                    );
                } else {
                    println!(
                        "[DEBUG] STATE ignorado: documento '{}' ya tiene contenido",
                        canal
                    );
                }
            } else {
                eprintln!(
                    "[WARN] STATE recibido pero no hay documento abierto en '{}'",
                    direccion
                );
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{}'", direccion);
        }
    }

    fn manejar_leave(
        log: &Arc<Mutex<Vec<String>>>,
        documento: &Arc<Mutex<Option<Documento>>>,
        canal: &str,
        usuario: &str,
        direccion: &str,
    ) {
        if let Ok(mut doc_guard) = documento.lock() {
            if let Some(doc) = doc_guard.as_mut() {
                doc.usuarios.remove(usuario);
                if let Ok(mut log_guard) = log.lock() {
                    log_guard.push(format!(
                        "[LEAVE] [{}:{}] Usuario '{}' removido",
                        direccion, canal, usuario
                    ));
                }
                println!(
                    "[DEBUG] Usuario '{}' removido del documento '{}'",
                    usuario, canal
                );
            } else {
                eprintln!(
                    "[WARN] LEAVE recibido pero no hay documento abierto en '{}'",
                    direccion
                );
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{}'", direccion);
        }
    }

    pub fn enviar_prompt_llm(&mut self, prompt: &str, coordenadas: &str) -> Result<(), String> {
        let log_arc = Arc::clone(&self.log_consola);

        let nombre_doc = {
            let doc_guard = self
                .documento_actual
                .lock()
                .map_err(|_| "Lock falló".to_string())?;
            match &*doc_guard {
                Some(doc) => doc.nombre.clone(),
                None => return Err("No hay documento abierto".into()),
            }
        };

        let mensaje = format!("{nombre_doc}|{prompt}|{coordenadas}");

        println!(
            "[DEBUG] 📤 Enviando mensaje al canal 'LLM': '{}'",
            mensaje
        );

        self.publicar_mensaje(&log_arc, "LLM", &mensaje)
            .map_err(|e| format!("Error publicando al microservicio LLM: {:?}", e))
    }




}
