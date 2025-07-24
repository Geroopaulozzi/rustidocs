use common::conexion_nodo::ConexionNodo;
use common::documento::{Documento, TipoDocumento};
use common::element::Element;
use common::errors::Error;
use common::mensaje::MensajeRecibido;
use common::nodo_utils::cargar_nodos_master;
use common::parser::{extraer_canal_y_mensaje_pubsub, parse_element};
use common::serializer::serialize_element;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct Microservicio {
    pub id: String,
    pub user: String,
    pub password: String,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
    pub documentos: Arc<Mutex<HashMap<String, Documento>>>,
}

impl Microservicio {
    pub fn nuevo() -> Self {
        let id = Self::generar_id();
        Self {
            id,
            user: "camel_case".to_string(),
            password: "camel_case".to_string(),
            nodos: HashMap::new(),
            documentos: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn generar_id() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("microservicio-{nanos}")
    }

    pub fn iniciar(&mut self) -> Result<(), Error> {
        // 1) Cargar direcciones de los nodos masters (usa tu función existente).
        let nodos = cargar_nodos_master();

        if nodos.is_empty() {
            eprintln!("[Microservicio] No se encontraron nodos master en la configuración");
            return Err(Error::ConnectionLost);
        }

        // 2) Conectar a cada nodo con handshake.
        for (_id, direccion) in nodos {
            match self.conectar_y_autenticar_nodo(&direccion) {
                Ok(nodo) => {
                    self.nodos.insert(direccion.clone(), nodo.clone());
                    self.lanzar_hilo_escucha_pubsub(nodo.clone(), direccion.clone());
                }
                Err(e) => {
                    eprintln!("[Microservicio] Error conectando nodo '{direccion}': {e}");
                    // Podrías decidir si abortar el inicio o seguir con los demás nodos.
                }
            }
        }

        // 3) Lanzar hilo global de persistencia periódica.
        self.lanzar_hilo_persistencia();

        Ok(())
    }

    fn conectar_y_autenticar_nodo(
        &self,
        direccion: &str,
    ) -> Result<Arc<Mutex<ConexionNodo>>, Error> {
        let mut nodo = ConexionNodo::nuevo(direccion)?;

        // Handshake en stream de comandos
        if let Some(stream) = nodo.stream_comandos.as_mut() {
            self.realizar_handshake(stream)?;
        } else {
            return Err(Error::ConnectionLost);
        }

        // Handshake en stream de pubsub
        if let Some(stream) = nodo.stream_pubsub.as_mut() {
            self.realizar_handshake(stream)?;
        } else {
            return Err(Error::ConnectionLost);
        }

        Ok(Arc::new(Mutex::new(nodo)))
    }

    fn realizar_handshake(&self, stream: &mut TcpStream) -> Result<(), Error> {
        let handshake_message =
            Element::RedisString(format!("HELLO AUTH {} {}", self.user, self.password));
        match Self::enviar_y_esperar_respuesta(stream, &handshake_message) {
            Some(Element::ErrorType(msg)) => {
                eprintln!("[Microservicio] Error en handshake: {msg}");
                Err(Error::InvalidCredentials)
            }
            Some(_) => Ok(()),
            None => {
                eprintln!("[Microservicio] Handshake fallido: sin respuesta");
                Err(Error::ConnectionLost)
            }
        }
    }

    fn lanzar_hilo_escucha_pubsub(&self, nodo: Arc<Mutex<ConexionNodo>>, direccion: String) {
        let documentos = Arc::clone(&self.documentos);
        let id_local = self.id.clone(); // ⚠️ Capturamos el ID antes de entrar al hilo
        let nodos = self.nodos.clone();

        std::thread::spawn(move || {
            let (mut stream_pubsub, stream_comandos_clonado) = {
                let nodo_guard = match nodo.lock() {
                    Ok(g) => g,
                    Err(_) => {
                        eprintln!("Error lockeando nodo");
                        return;
                    }
                };

                let pubsub = nodo_guard
                    .stream_pubsub
                    .as_ref()
                    .and_then(|s| s.try_clone().ok());

                let comandos = nodo_guard
                    .stream_comandos
                    .as_ref()
                    .and_then(|s| s.try_clone().ok());

                match (pubsub, comandos) {
                    (Some(p), Some(c)) => (p, c),
                    _ => {
                        eprintln!("No se pudieron clonar los streams");
                        return;
                    }
                }
            }; // 🔓 lock soltado

            // Suscribirse al canal_control
            let comando = Element::List(vec![
                Element::RedisString("SUBSCRIBE".into()),
                Element::RedisString("canal_control".into()),
            ]);
            if Self::enviar_y_esperar_respuesta(&mut stream_pubsub, &comando).is_none() {
                eprintln!("[Microservicio] Error suscribiendo a canal_control en '{direccion}'");
                return;
            }

            let mut buf = Vec::new();
            let mut temp_buf = [0u8; 1024];
            loop {
                match stream_pubsub.read(&mut temp_buf) {
                    Ok(0) => {
                        eprintln!("[Microservicio] Conexión cerrada en '{direccion}'");
                        break;
                    }
                    Ok(n) => {
                        buf.extend_from_slice(&temp_buf[..n]);
                        match parse_element(&mut buf) {
                            Ok(Some(msg)) => {
                                if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(&msg)
                                {
                                    Self::interpretar_mensaje(
                                        &documentos,
                                        &nodos, // ✅ nuevo parámetro agregado
                                        &canal,
                                        &payload,
                                        stream,
                                        &id_local,
                                    );
                                } else {
                                    eprintln!(
                                        "[Microservicio] Mensaje PubSub inválido en '{}': {:?}",
                                        direccion, msg
                                    );
                                }
                            }
                            Ok(None) => {
                                // Mensaje incompleto, continuar leyendo
                            }
                            Err(e) => {
                                eprintln!(
                                    "[Microservicio] Error parseando mensaje en '{}': {}",
                                    direccion, e
                                );
                                break;
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[Microservicio] Error leyendo del stream en '{direccion}': {e}",);
                        break;
                    }
                }
            }
            eprintln!("[Microservicio] Hilo escucha terminado para '{direccion}'");
        });
    }

    fn lanzar_hilo_persistencia(&self) {
        let documentos = Arc::clone(&self.documentos);
        let nodos = self.nodos.clone();

        std::thread::spawn(move || {
            loop {
                std::thread::sleep(std::time::Duration::from_secs(30));

                let docs = match documentos.lock() {
                    Ok(d) => d.clone(),
                    Err(_) => {
                        eprintln!("[Microservicio] Error lockeando documentos en persistencia");
                        continue;
                    }
                };

                for (canal, doc) in docs.iter() {
                    for (_dir, nodo_arc) in nodos.iter() {
                        if let Ok(mut nodo) = nodo_arc.lock() {
                            if let Some(stream) = nodo.stream_comandos.as_mut() {
                                // Obtener tipo como string
                                let tipo_str = match doc.tipo_documento {
                                    TipoDocumento::Texto => "TEXTO",
                                    TipoDocumento::Planilla => "PLANILLA",
                                };

                                // Obtener contenido actual como string
                                let contenido_str = doc.obtener_contenido_como_string();

                                // Armar el valor con el prefijo del tipo
                                let valor = format!("{tipo_str}|{contenido_str}");

                                // Armar el comando SET con el contenido etiquetado
                                let comando = Element::List(vec![
                                    Element::RedisString("SET".into()),
                                    Element::RedisString(canal.clone()),
                                    Element::RedisString(valor),
                                ]);

                                if Self::enviar_y_esperar_respuesta(stream, &comando).is_none() {
                                    eprintln!(
                                        "[Microservicio] Error persistiendo documento '{canal}'",
                                    );
                                } else {
                                    println!(
                                        "[Microservicio] Documento '{}' persistido en '{}'",
                                        canal, nodo.direccion
                                    );
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    fn interpretar_mensaje(
        documentos: &Arc<Mutex<HashMap<String, Documento>>>,
        nodos: &HashMap<String, Arc<Mutex<ConexionNodo>>>,
        canal: &str,
        payload: &str,
        stream: &mut TcpStream,
        id_local: &str,
    ) {
        eprintln!("[MS] Recibido en canal '{canal}': '{payload}'");

        match MensajeRecibido::parsear(payload, id_local) {
            Some(MensajeRecibido::Nuevo {
                     request_id: None, ..
                 }) => {
                eprintln!("[MS] Ignorando NUEVO sin request_id.");
            }
            Some(MensajeRecibido::Nuevo {
                     nombre,
                     tipo_documento,
                     request_id: Some(request_id),
                 }) => {
                eprintln!(
                    "[MS] Interpretado como NUEVO - nombre: '{}', tipo: {:?}, request_id: '{}'",
                    nombre, tipo_documento, request_id
                );
                Self::manejar_nuevo(
                    documentos,
                    nodos,
                    &nombre,
                    tipo_documento,
                    &request_id,
                    stream,
                );
            }
            Some(MensajeRecibido::Abrir {
                     nombre,
                     request_id,
                     ..
                 }) => {
                eprintln!(
                    "[MS] Interpretado como ABRIR - nombre: '{}', request_id: '{}'",
                    nombre, request_id
                );
                Self::manejar_abrir(documentos, &nombre, &request_id, stream);
            }
            Some(MensajeRecibido::Join { usuario }) => {
                eprintln!("[MS] Interpretado como JOIN de '{}'", usuario);
                Self::manejar_join(documentos, canal, &usuario, stream);
            }
            Some(MensajeRecibido::Edit {
                     inicio,
                     fin,
                     contenido,
                     ..
                 }) => {
                eprintln!(
                    "[MS] Interpretado como EDIT [{}:{}] '{}'",
                    inicio, fin, contenido
                );
                Self::manejar_edit(documentos, canal, inicio, fin, &contenido);
            }
            Some(MensajeRecibido::Leave { usuario }) => {
                eprintln!("[MS] Interpretado como LEAVE de '{}'", usuario);
                Self::manejar_leave(documentos, canal, &usuario);
            }
            Some(MensajeRecibido::State { .. }) => {
                eprintln!("[MS] Ignorando STATE");
            }
            Some(MensajeRecibido::CanalAsignado { .. }) => {
                eprintln!("[MS] Ignorando CANAL (mensaje para cliente)");
            }
            Some(MensajeRecibido::Error { .. }) => {
                eprintln!("[MS] Ignorando ERROR (mensaje para cliente)");
            }
            None => {
                eprintln!(
                    "[MS] ❌ Mensaje inválido o no reconocido en canal '{canal}': '{payload}'"
                );
            }
        }
    }

    fn manejar_nuevo(
        documentos: &Arc<Mutex<HashMap<String, Documento>>>,
        nodos: &HashMap<String, Arc<Mutex<ConexionNodo>>>,
        nombre_doc: &str,
        tipo_documento: TipoDocumento,
        request_id: &str,
        stream_control: &mut TcpStream,
    ) {
        // 1. Lockear los documentos
        let mut docs = match documentos.lock() {
            Ok(d) => d,
            Err(_) => {
                eprintln!("[Microservicio] Error lockeando documentos al procesar NUEVO");
                return;
            }
        };

        // 2. Si el documento ya existe, responder error
        if docs.contains_key(nombre_doc) {
            let error_msg = format!("ERROR|Ya existe|{}", request_id);
            if let Err(e) = stream_control.write_all(error_msg.as_bytes()) {
                eprintln!("[Microservicio] Error enviando ERROR por NUEVO: {}", e);
            }
            return;
        }

        // 3. Crear y registrar el documento
        let doc = Documento::nuevo(nombre_doc, tipo_documento);
        docs.insert(nombre_doc.to_string(), doc);

        println!(
            "[Microservicio] Documento '{}' creado como {:?} desde NUEVO",
            nombre_doc, tipo_documento
        );

        drop(docs); // 🔓 Soltar el lock temprano

        // 4. Suscribirse al canal del documento en todos los nodos
        for (_dir, nodo_arc) in nodos {
            if let Ok(mut nodo) = nodo_arc.lock() {
                if let Some(stream) = nodo.stream_pubsub.as_mut() {
                    let comando = Element::List(vec![
                        Element::RedisString("SUBSCRIBE".into()),
                        Element::RedisString(nombre_doc.into()),
                    ]);
                    let _ = Microservicio::enviar_elemento_estatico(stream, &comando);
                }

                // 5. Persistir con SET en stream de comandos
                if let Some(stream) = nodo.stream_comandos.as_mut() {
                    let tipo_str = match tipo_documento {
                        TipoDocumento::Texto => "TEXTO",
                        TipoDocumento::Planilla => "PLANILLA",
                    };
                    let valor = format!("{}|", tipo_str); // contenido vacío
                    let comando = Element::List(vec![
                        Element::RedisString("SET".into()),
                        Element::RedisString(nombre_doc.into()),
                        Element::RedisString(valor),
                    ]);
                    let _ = Microservicio::enviar_elemento_estatico(stream, &comando);
                }
            }
        }

        // 6. Responder Canal|canal|request_id al canal_control
        let ok_msg = format!("CANAL|{}|{}", nombre_doc, request_id);
        if let Err(e) = stream_control.write_all(ok_msg.as_bytes()) {
            eprintln!("[Microservicio] Error enviando CANAL por NUEVO: {}", e);
        }
    }

    fn manejar_join(
        documentos: &Arc<Mutex<HashMap<String, Documento>>>,
        canal: &str,
        usuario: &str,
        stream: &mut TcpStream,
    ) {
        eprintln!("[Microservicio] JOIN recibido {usuario}");
        if usuario.is_empty() {
            eprintln!("[Microservicio] JOIN con usuario vacío en canal '{canal}'");
            return;
        }

        let (contenido_actual, usuarios_actuales, tipo_documento) = {
            if let Ok(mut docs) = documentos.lock() {
                let doc = docs
                    .entry(canal.to_string())
                    .or_insert_with(|| {
                        eprintln!(
                            "[Microservicio] JOIN en documento inexistente '{canal}', creando como TEXTO por defecto"
                        );
                        Documento::nuevo(canal, TipoDocumento::Texto)
                    });
                doc.agregar_usuario(usuario);
                println!(
                    "[Microservicio] Cliente '{}' se unió al documento '{}' (tipo: {:?})",
                    usuario, canal, doc.tipo_documento
                );
                (
                    doc.obtener_contenido_como_string(),
                    doc.obtener_usuarios_como_lista(),
                    doc.tipo_documento,
                )
            } else {
                eprintln!("[Microservicio] Error lockeando documentos al procesar JOIN");
                return;
            }
        };

        let tipo_doc_str = match tipo_documento {
            TipoDocumento::Texto => "TEXTO",
            TipoDocumento::Planilla => "PLANILLA",
        };

        let state_msg = format!(
            "STATE|{}|[{}]|{}|{}",
            contenido_actual,
            usuarios_actuales.join(","),
            tipo_doc_str,
            usuario,
        );

        if !Self::publicar_mensaje(stream, canal, &state_msg) {
            eprintln!("[Microservicio] Error enviando STATE al canal '{}'", canal);
        } else {
            println!(
                "[Microservicio] STATE enviado al canal '{}' tras JOIN",
                canal
            );
        }
    }


    fn manejar_abrir(
        documentos: &Arc<Mutex<HashMap<String, Documento>>>,
        nombre_doc: &str,
        request_id: &str,
        stream_control: &mut TcpStream,
    ) {
        let docs = match documentos.lock() {
            Ok(d) => d,
            Err(_) => {
                eprintln!("[Microservicio] Error lockeando documentos al procesar ABRIR");
                return;
            }
        };

        if docs.contains_key(nombre_doc) {
            let ok_msg = format!("CANAL|{}|{}", nombre_doc, request_id);
            if let Err(e) = stream_control.write_all(ok_msg.as_bytes()) {
                eprintln!("[Microservicio] Error enviando OK por ABRIR: {}", e);
            } else {
                println!(
                    "[Microservicio] Solicitud ABRIR aceptada: '{}', request_id '{}'",
                    nombre_doc, request_id
                );
            }
        } else {
            let error_msg = format!("ERROR|No existe|{}", request_id);
            if let Err(e) = stream_control.write_all(error_msg.as_bytes()) {
                eprintln!("[Microservicio] Error enviando ERROR por ABRIR: {}", e);
            } else {
                println!(
                    "[Microservicio] Solicitud ABRIR rechazada: documento '{}' no existe",
                    nombre_doc
                );
            }
        }
    }


    pub fn publicar_mensaje(pubsub_stream: &mut TcpStream, canal: &str, mensaje: &str) -> bool {
        let comando = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(canal.into()),
            Element::RedisString(mensaje.into()),
        ]);
        let data = serialize_element(&comando);
        if stream.write_all(data.as_bytes()).is_err() {
            eprintln!("[Microservicio] Error publicando mensaje en canal '{canal}'");
            false
        } else {
            println!("[Microservicio] Mensaje publicado en canal '{canal}'");
            true
        }
    }
    fn manejar_leave(
        documentos: &Arc<Mutex<HashMap<String, Documento>>>,
        canal: &str,
        usuario: &str,
    ) {
        if usuario.is_empty() {
            eprintln!("[Microservicio] LEAVE con usuario vacío en canal '{canal}'");
            return;
        }

        if let Ok(mut docs) = documentos.lock() {
            if let Some(doc) = docs.get_mut(canal) {
                doc.usuarios.remove(usuario);
                println!("[Microservicio] Cliente '{usuario}' salió del documento '{canal}'");

                if doc.usuarios.is_empty() {
                    println!(
                        "[Microservicio] Documento '{canal}' sin usuarios activos, pero se mantiene en memoria."
                    );
                }
            }
        } else {
            eprintln!("[Microservicio] Error lockeando documentos al procesar LEAVE");
        }
    }

    fn manejar_edit(
        documentos: &Arc<Mutex<HashMap<String, Documento>>>,
        canal: &str,
        inicio: usize,
        fin: usize,
        nuevo: &str,
    ) {
        if let Ok(mut docs) = documentos.lock() {
            if let Some(doc) = docs.get_mut(canal) {
                if let Err(msg) = doc.actualizar_contenido_parcial(inicio, fin, nuevo) {
                    eprintln!("[Microservicio] Fallo al actualizar contenido en '{canal}': {msg}");
                }
            } else {
                eprintln!(
                    "[ADVERTENCIA] EDIT recibido para '{canal}' pero el documento no existe en el microservicio. Se espera que el mensaje NUEVO llegue antes.",
                );
            }
        } else {
            eprintln!("[Microservicio] Error lockeando documentos al procesar EDIT");
        }
    }

    /// Interpreta una respuesta Redis.
    /// Devuelve:
    /// - Ok(()) si fue +OK
    /// - Err(Some(ip:puerto)) si fue -MOVED
    /// - Err(None) si fue otro error
    fn interpretar_redireccion(elemento: &Element) -> Result<(), Option<String>> {
        match elemento {
            Element::RedisString(s) if s == "OK" => Ok(()),
            Element::RedisString(s) if s.starts_with("-MOVED") => {
                let partes: Vec<&str> = s.split_whitespace().collect();
                if partes.len() == 3 {
                    Err(Some(partes[2].to_string()))
                } else {
                    Err(None)
                }
            }
            _ => Err(None),
        }
    }

    /*fn hacer_set_con_redireccion(
        comando: &Element,
        nodo_origen: &Arc<Mutex<ConexionNodo>>,
        conexiones: &HashMap<String, Arc<Mutex<ConexionNodo>>>,
    ) {
        if let Ok(mut nodo) = nodo_origen.lock() {
            if let Some(stream) = nodo.stream_comandos.as_mut() {
                if let Some(respuesta) = Microservicio::enviar_y_esperar_respuesta(stream, comando) {
                    match Self::interpretar_redireccion(&respuesta) {
                        Ok(()) => {
                            println!("[Microservicio] SET exitoso en nodo_origen");
                        }
                        Err(Some(direccion)) => {
                            println!("[Microservicio] Recibido MOVED, redirigiendo a {}", direccion);
                            // Buscar conexión existente
                            if let Some(nodo_redir) = conexiones.get(&direccion) {
                                if let Ok(mut nodo) = nodo_redir.lock() {
                                    if let Some(stream2) = nodo.stream_comandos.as_mut() {
                                        let _ = Microservicio::enviar_y_esperar_respuesta(stream2, comando);
                                        println!("[Microservicio] SET reenviado a {}", direccion);
                                    }
                                }
                            } else {
                                eprintln!(
                                    "[Microservicio] ❌ No se encontró conexión para redirigir a {}",
                                    direccion
                                );
                            }
                        }
                        Err(None) => {
                            eprintln!("[Microservicio] ❌ Error inesperado tras SET");
                        }
                    }
                }
            }
        }
    }*/

    /*pub fn enviar_y_descartar_respuesta(stream: &mut TcpStream, elemento: &Element) -> bool {
        let data = serialize_element(elemento);
        if stream.write_all(data.as_bytes()).is_err() {
            return false;
        }

        let mut buffer = [0u8; 64];
        match stream.read(&mut buffer) {
            Ok(n) => {
                let respuesta = String::from_utf8_lossy(&buffer[..n]);
                println!("[MS] Respuesta descartada: {}", respuesta.trim_end());
                true
            }
            Err(e) => {
                eprintln!("[MS] Error leyendo respuesta de PUBLISH: {}", e);
                false
            }
        }
    }*/

    /// Envía un comando por el stream y espera una respuesta del servidor.
    pub fn enviar_y_esperar_respuesta(
        stream: &mut TcpStream,
        elemento: &Element,
    ) -> Option<Element> {
        let data = serialize_element(elemento);
        if stream.write_all(data.as_bytes()).is_err() {
            return None;
        }

        let mut buffer = [0u8; 1024];
        let n = stream.read(&mut buffer).ok()?;
        let mut datos = buffer[..n].to_vec();
        parse_element(&mut datos).ok()?
    }
}