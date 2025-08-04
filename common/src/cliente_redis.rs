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
use std::sync::mpsc::Sender;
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

    /// Nodo activo actual;
    pub nodo_actual: Option<Arc<Mutex<ConexionNodo>>>,

    pub hilo_escucha: Option<std::thread::JoinHandle<()>>,

    pub tx_control: Option<std::sync::mpsc::Sender<MensajeControl>>,

    respuestas_pendientes: Arc<Mutex<HashMap<String, Sender<MensajeRecibido>>>>,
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
            respuestas_pendientes: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn generar_id() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("cliente-{nanos}")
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
        self.log(&format!("Intentando conectar al nodo {direccion}"));
        self.cerrar_conexion_actual();
        let mut nodo = ConexionNodo::nuevo(direccion).map_err(|e| {
            self.log(&format!(
                "Error al crear ConexionNodo para {direccion}: {e}"
            ));
            Error::ConnectionLost
        })?;
        if let Some(stream_comandos) = nodo.stream_comandos.as_mut() {
            self.log(&format!(
                "Realizando handshake en stream_comandos a {direccion}"
            ));
            self.handshake(stream_comandos)?;
        } else {
            self.log("Stream de comandos no disponible después de crear el nodo");
            return Err(Error::ConnectionLost);
        }
        if let Some(stream_pubsub) = nodo.stream_pubsub.as_mut() {
            self.log(&format!(
                "Realizando handshake en stream_pubsub a {direccion}"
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

        self.log(&format!("Conectado y autenticado en nodo {direccion}"));
        Ok(())
    }

    pub fn lanzar_hilo_escucha_global(
        propio_id: String,
        documento: Arc<Mutex<Option<Documento>>>,
        log: Arc<Mutex<Vec<String>>>,
        nodo: Arc<Mutex<ConexionNodo>>,
        canal: String,
        rx_control: Receiver<MensajeControl>,
        tx_ready: Sender<()>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            println!("[THREAD] 🛰️ Hilo de escucha global iniciado para canal '{canal}'");

            // Clonar stream_pubsub
            let pubsub = {
                match nodo.lock() {
                    Ok(mut nodo_guard) => match nodo_guard.stream_pubsub.as_mut() {
                        Some(s) => s.try_clone().ok(),
                        None => {
                            eprintln!("[ERROR] stream_pubsub no disponible para '{canal}'");
                            None
                        }
                    },
                    Err(e) => {
                        eprintln!("[ERROR] No se pudo lockear nodo '{canal}': {e}");
                        None
                    }
                }
            };
            let mut pubsub = match pubsub {
                Some(s) => s,
                None => {
                    eprintln!("[ERROR] No se pudo clonar stream_pubsub en '{canal}'",);
                    return;
                }
            };

            // Enviar SUBSCRIBE
            if let Err(e) = Self::escribir_subscribe(&mut pubsub, &canal) {
                eprintln!("[ERROR] Falló enviar SUBSCRIBE al canal '{canal}': {e}");
                return;
            }
            println!("[THREAD] ✅ SUBSCRIBE enviado a canal '{canal}'",);

            // ✅ Avisamos que ya se puede continuar
            if let Err(e) = tx_ready.send(()) {
                eprintln!("[THREAD] ❌ No se pudo enviar confirmación de suscripción: {e}");
            }

            let mut buf = Vec::new();
            loop {
                // Check de señal de control
                match rx_control.try_recv() {
                    Ok(MensajeControl::Stop) => {
                        println!(
                            "[THREAD] Recibido Stop en '{canal}', enviando UNSUBSCRIBE y cerrando hilo"
                        );
                        let _ = Self::escribir_unsubscribe(&mut pubsub, &canal);
                        break;
                    }
                    Err(mpsc::TryRecvError::Empty) => {}
                    Err(mpsc::TryRecvError::Disconnected) => {
                        eprintln!(
                            "[THREAD] Canal de control desconectado en '{canal}', cerrando hilo",
                        );
                        break;
                    }
                }

                let mut temp_buf = [0u8; 1024];
                match pubsub.read(&mut temp_buf) {
                    Ok(0) => {
                        eprintln!("[INFO] Conexión cerrada en '{canal}'");
                        break;
                    }
                    Ok(n) => {
                        buf.extend_from_slice(&temp_buf[..n]);
                        loop {
                            match parse_element(&mut buf) {
                                Ok(Some(msg)) => {
                                    println!(
                                        "[DEBUG] Mensaje recibido en hilo escucha '{canal}': {msg}"
                                    );
                                    // Solo loguea si es confirmación de SUBSCRIBE
                                    if let Element::List(elements) = &msg {
                                        if let Some(Element::RedisString(cmd)) = elements.first() {
                                            if cmd.to_lowercase() == "subscribe" {
                                                println!(
                                                    "[THREAD] Confirmación SUBSCRIBE recibida en '{canal}'"
                                                );
                                            }
                                        }
                                    }
                                    Self::procesar_mensaje_pubsub(
                                        &documento, &log, &canal, &msg, &propio_id,
                                    );
                                }
                                Ok(None) => {
                                    break;
                                }
                                Err(e) => {
                                    eprintln!("[ERROR] Error parseando mensaje en '{canal}': {e}");
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[ERROR] Error leyendo del stream en '{canal}': {e}");
                        break;
                    }
                }
            }

            println!("[INFO] Hilo de escucha global finalizado para '{canal}'");
        })
    }

    /// Pide al microservicio el listado de documentos y lo devuelve.
    pub fn listar_documentos(&mut self) -> Result<Vec<String>, String> {
        // 1) construir nombre de canal de respuesta
        let resp_chan = format!("resp_docs_{}", self.id);

        // 2) suscribirnos
        self.suscribirse_a_canal(&resp_chan)
            .map_err(|e| format!("No pudo SUBSCRIBE {resp_chan}: {e:?}"))?;

        // 3) publicar LIST|<cliente_id>|<resp_chan>
        let req = format!("LIST|{}|{}", self.id, resp_chan);
        let log_arc = Arc::clone(&self.log_consola);
        eprintln!("[DEBUG CL] Publicando LIST: '{}'", req);
        self.publicar_mensaje(&log_arc, "canal_control", &req)
            .map_err(|e| format!("No pudo PUBLISH LIST: {e:?}"))?;

        // 4) clonar el pubsub stream
        let mut stream = {
            let nodo_arc = self.nodo_actual.as_ref().ok_or("No hay nodo activo")?;
            let mut nodo = nodo_arc.lock().map_err(|_| "Lock nodo falló")?;
            nodo.stream_pubsub
                .as_mut()
                .ok_or("No stream_pubsub")?
                .try_clone()
                .map_err(|_| "Clone pubsub falló")?
        };

        // 5) esperar un único mensaje RESP
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        eprintln!("[DEBUG CL] Esperando respuesta en '{resp_chan}'");
        loop {
            let n = stream
                .read(&mut tmp)
                .map_err(|e| format!("Error lectura pubsub: {e}"))?;
            if n == 0 {
                self.desuscribirse_de_canal(&resp_chan);
                return Err("Conexión cerrada".into());
            }
            buf.extend_from_slice(&tmp[..n]);

            // 6) doble loop: parsear todos los mensajes completos en el buffer
            loop {
                match parse_element(&mut buf) {
                    Ok(Some(mut msg)) => {
                        // Aplanar envoltorios de Pub/Sub: [[...]] → [...]
                        if let Element::List(elems) = &msg {
                            if elems.len() == 1 {
                                if let Element::List(inner) = &elems[0] {
                                    msg = Element::List(inner.clone());
                                }
                            }
                        }

                        // extraer canal y payload
                        if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(&msg) {
                            eprintln!("[DEBUG CL] Recibido en canal '{canal}': '{payload}'");

                            if canal == resp_chan {
                                // payload = "doc1,doc2,doc3"
                                let lista = if payload.is_empty() {
                                    Vec::new()
                                } else {
                                    payload.split(',').map(str::to_string).collect()
                                };
                                // 7) desuscribirse
                                self.desuscribirse_de_canal(&resp_chan);
                                return Ok(lista);
                            }
                        }
                    }
                    Ok(None) => break, // No hay mensaje completo todavía
                    Err(e) => {
                        eprintln!("[DEBUG CL] Error parseando respuesta: {e}");
                        break;
                    }
                }
            }
        }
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
                                "[INFO] Mensaje de control PubSub recibido en '{direccion}': {mensaje}"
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
                                "[WARN] ❗ No se pudo parsear mensaje 'message' en nodo '{direccion}': {mensaje}"
                            );
                        }
                        return;
                    }
                    _ => {
                        eprintln!(
                            "[WARN] ❗ Tipo de mensaje PubSub desconocido en nodo '{direccion}': {mensaje}"
                        );
                        return;
                    }
                }
            }
        }
        eprintln!(
            "[WARN] ❗ Mensaje PubSub con formato inesperado en nodo '{direccion}': {mensaje}"
        );
    }

    pub fn handshake(&self, stream: &mut TcpStream) -> Result<(), Error> {
        if let (Some(user), Some(password)) = (self.user.as_ref(), self.password.as_ref()) {
            let handshake_message = Element::RedisString(format!("HELLO AUTH {user} {password}"));
            match self.enviar_elemento_en_stream(stream, &handshake_message) {
                Some(Element::ErrorType(msg)) => {
                    self.log(&format!("Error en handshake: {msg}"));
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
                    "Error al parsear respuesta en stream personalizado: {e}"
                ));
                return None;
            }
        };

        self.log(&format!(
            "> {}\n{respuesta:?}",
            element_to_string_comando(elemento)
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
                self.log(&format!("Error al parsear respuesta: {e}"));
                return None;
            }
        };

        if let Some(Element::ErrorType(msg)) = &respuesta {
            if msg.starts_with("-MOVED") {
                if let Some(nuevo_ip_port) = msg.split_whitespace().nth(2) {
                    self.log(&format!("Redirigiendo a nuevo nodo: {nuevo_ip_port}"));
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
            "> {}\n{respuesta:?}",
            element_to_string_comando(elemento)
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
                log_guard.push(format!("[TRACE] Respuesta al PUBLISH: {resp}",));
            }
            Ok(())
        } else {
            if let Ok(mut log_guard) = log.lock() {
                log_guard.push(format!("[ERROR] Falló el PUBLISH en canal '{canal}'"));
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
            log_guard.push(format!("[TRACE] Respuesta al PUBLISH: {respuesta:?}"));
        }

        Ok(())
    }

    /// Envia SUBSCRIBE usando el nodo_actual del cliente.
    /// Devuelve Ok si se pudo enviar correctamente, o un Error si falla.
    pub fn suscribirse_a_canal(&mut self, canal: &str) -> Result<(), Error> {
        self.log(&format!("[TRACE] Enviando SUBSCRIBE para '{canal}'"));

        let mut stream_clon = {
            let nodo = self.nodo_actual.as_ref().ok_or_else(|| {
                self.log("No hay nodo_actual configurado al suscribirse");
                Error::ConnectionLost
            })?;

            let mut nodo_lock = nodo.lock().map_err(|e| {
                self.log(&format!("No se pudo lockear nodo_actual: {e}"));
                Error::ConnectionLost
            })?;

            let stream = nodo_lock.stream_pubsub.as_mut().ok_or_else(|| {
                self.log("No hay stream_pubsub disponible en nodo_actual");
                Error::ConnectionLost
            })?;

            stream.try_clone().map_err(|e| {
                self.log(&format!("No se pudo clonar stream_pubsub: {e}"));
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
            self.log(&format!("[TRACE] SUBSCRIBE enviado para '{canal}'"));
            Ok(())
        } else {
            self.log(&format!(
                "[ERROR] Falló el envío del SUBSCRIBE para '{canal}'"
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
                self.log(&format!("[ERROR] No se pudo lockear documento_actual: {e}"));
                return;
            }
        };

        // 🔄 1) Avisar a otros usuarios que abandonamos el documento (fuera del lock)
        let log_arc = Arc::clone(&self.log_consola);
        let mensaje_leave = format!("LEAVE|{}", self.id);
        if let Err(e) = self.publicar_mensaje(&log_arc, &nombre, &mensaje_leave) {
            self.log(&format!(
                "[ERROR] No se pudo enviar LEAVE al cerrar documento: {e:?}"
            ));
        }

        // 🔄 2) Mandar señal de cierre al hilo de escucha si existe
        if let Some(tx) = self.tx_control.take() {
            if let Err(e) = tx.send(MensajeControl::Stop) {
                self.log(&format!(
                    "[ERROR] No se pudo enviar Stop al hilo de escucha: {e:?}"
                ));
            }
        } else {
            self.log("[WARN] No hay hilo de escucha activo al cerrar documento");
        }

        // 🔓 4) Limpiar el documento localmente (lock corto solo para limpiar)
        if let Ok(mut doc_guard) = self.documento_actual.lock() {
            *doc_guard = None;
        } else {
            self.log(
                "[ERROR] No se pudo lockear documento_actual para limpiar al cerrar documento",
            );
        }

        self.log(&format!(
            "[INFO] Documento '{nombre}' cerrado correctamente",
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
                    "UNSUBSCRIBE enviado para '{canal}', respuesta: {resp}"
                ));
            }
            None => {
                self.log(&format!(
                    "[ERROR] No se pudo enviar UNSUBSCRIBE para '{canal}'"
                ));
            }
        }
    }
    pub fn abrir_documento(&mut self, nombre: &str) -> Result<(), String> {
        self.log(&format!("Solicitando apertura de documento '{nombre}'",));

        let request_id = format!("req-{}", Self::generar_id());
        let mensaje = format!("ABRIR|{nombre}|{}|{request_id}", self.id);

        // Canal para recibir respuesta CANAL/ERROR
        let (tx, _) = std::sync::mpsc::channel::<MensajeRecibido>();
        self.respuestas_pendientes
            .lock()
            .map_err(|_| "No se pudo lockear respuestas_pendientes".to_string())?
            .insert(request_id.to_string(), tx);

        // 1. Esperamos mensaje CANAL del microservicio
        let respuesta = self
            .solicitar_y_esperar_respuesta(&mensaje, &request_id)
            .map_err(|e| format!("Error esperando respuesta del microservicio: {e}"))?;
        self.desuscribirse_de_canal("canal_control");
        let (canal, tipo_documento) = match respuesta {
            MensajeRecibido::CanalAsignado {
                canal,
                tipo_documento,
                ..
            } => (canal, tipo_documento),
            MensajeRecibido::Error { motivo, .. } => {
                return Err(format!("No se pudo abrir el documento: {motivo}"));
            }
            _ => return Err("Respuesta inesperada del microservicio".into()),
        };

        self.log(&format!("Canal asignado: {canal}"));
        println!("1) Se confirma que se encontro el archivo");
        // 2. Creamos documento local vacío y lanzamos hilo
        //    Se usará tipo TEXTO por defecto (será corregido por el STATE luego)
        let (tx_escucha, rx_escucha) = std::sync::mpsc::channel();
        let contenido_vacio = Element::RedisString(String::new());
        self.abrir_editor_y_lanzar_hilo(&canal, &contenido_vacio, tipo_documento, tx_escucha)?;

        // 3. Esperamos a que el hilo confirme que ya se suscribió
        rx_escucha
            .recv_timeout(std::time::Duration::from_secs(5))
            .map_err(|_| {
                "Timeout esperando confirmación de suscripción en hilo escucha".to_string()
            })?;

        // 4. Enviamos JOIN
        let join_msg = format!("JOIN|{}", self.id);
        let log_consola = self.log_consola.clone();
        self.publicar_mensaje(&log_consola, &canal, &join_msg)
            .map_err(|e| format!("Fallo al enviar JOIN a '{canal}': {e:?}"))?;

        Ok(())
    }

    fn abrir_editor_y_lanzar_hilo(
        &mut self,
        nombre: &str,
        contenido: &Element,
        tipo_documento: TipoDocumento,
        tx_ready: Sender<()>,
    ) -> Result<(), String> {
        {
            let mut doc_guard = self
                .documento_actual
                .lock()
                .map_err(|e| format!("No se pudo lockear documento_actual: {e}"))?;
            let mut doc = Documento::nuevo(nombre, tipo_documento);
            doc.actualizar_contenido(contenido);
            *doc_guard = Some(doc);
        }

        let nodo = self
            .nodo_actual
            .as_ref()
            .ok_or_else(|| "No hay nodo conectado al que suscribirse".to_string())?
            .clone();

        let (tx_control, rx_control) = std::sync::mpsc::channel();
        let handle = ClienteRedis::lanzar_hilo_escucha_global(
            self.id.clone(),
            Arc::clone(&self.documento_actual),
            Arc::clone(&self.log_consola),
            nodo,
            nombre.to_string(),
            rx_control,
            tx_ready,
        );

        self.tx_control = Some(tx_control);
        self.hilo_escucha = Some(handle);
        Ok(())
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
        tipo_documento: TipoDocumento,
    ) -> Result<(), String> {
        eprintln!(
            "[DEBUG 1] crear_documento - solicitando creación de '{nombre}' tipo {tipo_documento:?}"
        );
        self.log(&format!(
            "Solicitando creación de documento '{nombre}' de tipo {tipo_documento:?}"
        ));

        let tipo_str = match tipo_documento {
            TipoDocumento::Texto => "TEXTO",
            TipoDocumento::Planilla => "PLANILLA",
        };

        let request_id = format!("req-{}", Self::generar_id());
        let comando = format!("NUEVO|{nombre}|{tipo_str}|{request_id}");
        eprintln!("[DEBUG 2] crear_documento - comando generado: {comando}");

        // Esperamos la respuesta del microservicio
        let respuesta = self
            .solicitar_y_esperar_respuesta(&comando, &request_id)
            .map_err(|e| {
                eprintln!("[DEBUG 3] crear_documento - error esperando respuesta: {e}");
                format!("Error esperando respuesta del microservicio: {e}")
            })?;
        self.desuscribirse_de_canal("canal_control");

        let (canal, tipo_documento) = match respuesta {
            MensajeRecibido::CanalAsignado {
                canal,
                tipo_documento,
                ..
            } => (canal, tipo_documento),
            MensajeRecibido::Error { motivo, .. } => {
                eprintln!("[DEBUG 5] crear_documento - error recibido: {motivo}");
                return Err(format!("No se pudo crear el documento: {motivo}"));
            }
            _otro => {
                return Err("Respuesta inesperada al crear documento".into());
            }
        };

        self.log(&format!("[INFO] Canal asignado: {canal}"));

        // Creamos el documento local vacío y lanzamos hilo
        let (tx_escucha, rx_escucha) = std::sync::mpsc::channel();
        let contenido_vacio = Element::RedisString(String::new());
        eprintln!("[DEBUG 6] crear_documento - lanzando hilo de escucha");

        self.abrir_editor_y_lanzar_hilo(&canal, &contenido_vacio, tipo_documento, tx_escucha)
            .map_err(|e| {
                eprintln!("[DEBUG 6] Error al lanzar hilo de escucha: {e}");
                e
            })?;

        eprintln!("[DEBUG 7] crear_documento - esperando confirmación de suscripción...");

        _ = rx_escucha
            .recv_timeout(std::time::Duration::from_secs(5))
            .map_err(|_| {
                eprintln!("[DEBUG 8] crear_documento - timeout esperando confirmación de hilo");
                "Timeout esperando confirmación de suscripción en hilo escucha".to_string()
            });

        eprintln!("[DEBUG 9] crear_documento - suscripción confirmada, enviando JOIN");

        let join_msg = format!("JOIN|{}", self.id);
        let log_consola = self.log_consola.clone();
        self.publicar_mensaje(&log_consola, &canal, &join_msg)
            .map_err(|e| {
                eprintln!("[DEBUG 10] crear_documento - error enviando JOIN: {e:?}");
                format!("Error al enviar JOIN a '{canal}': {e:?}")
            })?;

        eprintln!("[DEBUG 11] crear_documento - finalizado correctamente ✅");
        Ok(())
    }

    fn solicitar_y_esperar_respuesta(
        &mut self,
        comando: &str,
        request_id: &str,
    ) -> Result<MensajeRecibido, String> {
        use std::io::Read;
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        // 1. Clonamos nodo y sacamos lo necesario bajo lock
        let nodo = self
            .nodo_actual
            .as_ref()
            .ok_or_else(|| "No hay nodo conectado".to_string())?
            .clone();

        // Scope reducido del lock: solo extraemos `stream_pubsub` y `stream_comandos`
        let mut stream_pubsub_clon = {
            let guard = nodo
                .lock()
                .map_err(|_| "No se pudo lockear nodo".to_string())?;

            guard
                .stream_pubsub
                .as_ref()
                .ok_or_else(|| "Stream pubsub no disponible".to_string())?
                .try_clone()
                .map_err(|e| format!("No se pudo clonar stream_pubsub: {e}"))?
        };

        self.suscribirse_a_canal("canal_control")
            .map_err(|e| format!("Error al suscribirse: {e:?}"))?;

        let (tx, rx) = mpsc::channel();
        let id_local = self.id.clone();
        let request_id = request_id.to_string();

        thread::spawn(move || {
            use crate::parser::{extraer_canal_y_mensaje_pubsub, parse_element};
            let mut buf = Vec::new();
            let mut message_unheard = true;
            while message_unheard {
                let mut temp_buf = [0u8; 1024];
                match stream_pubsub_clon.read(&mut temp_buf) {
                    Ok(0) => message_unheard = false,
                    Ok(n) => {
                        buf.extend_from_slice(&temp_buf[..n]);
                        loop {
                            match parse_element(&mut buf) {
                                Ok(Some(elemento)) => {
                                    if let Some((_canal, payload)) =
                                        extraer_canal_y_mensaje_pubsub(&elemento)
                                    {
                                        if let Some(msg) =
                                            MensajeRecibido::parsear(&payload, &id_local)
                                        {
                                            match &msg {
                                                MensajeRecibido::CanalAsignado {
                                                    request_id: rid,
                                                    ..
                                                }
                                                | MensajeRecibido::Error {
                                                    request_id: rid, ..
                                                } if rid == &request_id => {
                                                    let _ = tx.send(msg.clone());
                                                    message_unheard = false;
                                                    break;
                                                }
                                                _ => {}
                                            }
                                        }
                                    }
                                }
                                Ok(None) => break,
                                Err(e) => {
                                    eprintln!("[ERROR hilo] Error parseando RESP: {e}");
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[ERROR hilo] Error leyendo stream: {e}");
                        break;
                    }
                }
            }
        });

        // ✅ 5. Publicar comando luego de que el hilo de escucha ya está corriendo
        let canal = "canal_control";
        let log = self.log_consola.clone();
        self.publicar_mensaje(&log, canal, comando)
            .map_err(|e| format!("Error publicando comando: {e:?}"))?;

        // ✅ 6. Esperar respuesta del hilo (sin locks activos)
        rx.recv_timeout(Duration::from_secs(5))
            .map_err(|_| "Timeout esperando respuesta del microservicio".to_string())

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
            .map_err(|e| format!("No se pudo lockear documento_actual: {e}"))?;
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
        if let Some(msg) = MensajeRecibido::parsear(mensaje, propio_id) {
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
                    ..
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
                            "[INFO] [{direccion}] Nuevo documento anunciado en canal '{canal}'"
                        ));
                    }
                }
                MensajeRecibido::List { .. } => {}
                MensajeRecibido::Abrir { .. }
                | MensajeRecibido::CanalAsignado { .. }
                | MensajeRecibido::Error { .. } => {}
            }
        } else {
            eprintln!("[DEBUG] Mensaje no reconocido o ignorado en '{direccion}': '{mensaje}'");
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
                        "[JOIN] [{direccion}:{}] Usuario '{usuario}' agregado",
                        doc.nombre
                    ));
                }

                println!(
                    "[DEBUG] Usuario '{usuario}' agregado al documento '{}'",
                    doc.nombre
                );
            } else {
                eprintln!("[WARN] JOIN recibido pero no hay documento abierto en '{direccion}'");
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{direccion}'");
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
            "[DEBUG] EDIT recibido para '{canal}', reemplazando {inicio}..{fin} con '{contenido}'"
        );
        if usuario == propio_id {
            // Ignorar edit propio para evitar duplicación
            println!("[DEBUG] Ignorando EDIT propio recibido en '{canal}'");
            return;
        }

        if let Ok(mut doc_guard) = documento.lock() {
            if let Some(doc) = doc_guard.as_mut() {
                if let Err(e) = doc.actualizar_contenido_parcial(inicio, fin, contenido) {
                    eprintln!("[ERROR] Falló actualizar contenido parcial en '{direccion}': {e}",);
                } else if let Ok(mut log_guard) = log.lock() {
                    log_guard.push(format!(
                        "[EDIT] [{direccion}:{canal}] {inicio}..{fin} -> '{contenido}'"
                    ));
                }
            } else {
                eprintln!("[WARN] EDIT recibido pero no hay documento abierto en '{direccion}'");
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{direccion}'");
        }
    }

    fn manejar_state(
        documento: &Arc<Mutex<Option<Documento>>>,
        log: &Arc<Mutex<Vec<String>>>,
        canal: &str,
        contenido: &Element,
        usuarios: Vec<String>,
        tipo_documento: TipoDocumento,
        direccion: &str,
    ) {
        let mut doc_guard = match documento.lock() {
            Ok(lock) => lock,
            Err(e) => {
                eprintln!(
                    "[ERROR] [{direccion}:{canal}] No se pudo obtener lock del documento: {e}"
                );
                return;
            }
        };

        match doc_guard.as_mut() {
            Some(doc) => {
                doc.actualizar_contenido(contenido);
                doc.tipo_documento = tipo_documento;
                doc.usuarios = usuarios.into_iter().collect();

                if let Ok(mut log_guard) = log.lock() {
                    log_guard.push(format!(
                        "[STATE] [{direccion}:{canal}] Documento sincronizado con contenido y usuarios"
                    ));
                } else {
                    eprintln!(
                        "[WARN] [{direccion}:{canal}] No se pudo obtener lock del log al aplicar STATE"
                    );
                }

                println!(
                    "[DEBUG] [{direccion}:{canal}] STATE aplicado: tipo {tipo_documento:?}, {} usuarios",
                    doc.usuarios.len()
                );
            }
            None => {
                eprintln!(
                    "[WARN] [{direccion}:{canal}] STATE recibido pero no hay documento abierto"
                );
            }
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
                        "[LEAVE] [{direccion}:{canal}] Usuario '{usuario}' removido"
                    ));
                }
            } else {
                eprintln!("[WARN] LEAVE recibido pero no hay documento abierto en '{direccion}'");
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear documento en '{direccion}'",);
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

        println!("[DEBUG] 📤 Enviando mensaje al canal 'LLM': '{mensaje}'");

        self.publicar_mensaje(&log_arc, "LLM", &mensaje)
            .map_err(|e| format!("Error publicando al microservicio LLM: {e:?}"))
    }
}
