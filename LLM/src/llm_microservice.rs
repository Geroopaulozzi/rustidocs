use common::conexion_nodo::ConexionNodo;
use common::documento::TipoDocumento;
use common::element::Element;
use common::errors::Error;
use common::mensaje::MensajeRecibido;
use common::nodo_utils::cargar_nodos_master;
use common::parser::{extraer_canal_y_mensaje_pubsub, parse_element};
use common::serializer::serialize_element;
use common::threadpool::ThreadPool;
use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::{Value, json};
use servidor::server_logger::Event::ErrorEvent;
use servidor::server_logger::{Event, ServerLogger};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub struct LlmMicroservice {
    user: String,
    password: String,
    api_key: String,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
    threadpool: ThreadPool,
    logger: Sender<Event>,
}

impl LlmMicroservice {
    pub fn new(
        api_key: String,
        threads: Option<usize>,
        log_path: String,
        log_verbose_mode: bool,
    ) -> LlmMicroservice {
        let mut server_logger = ServerLogger::new(log_path, log_verbose_mode);
        let logger = server_logger.get_sender();
        thread::spawn(move || server_logger.listen());
        let user = "camel_case".to_string();
        let password = "camel_case".to_string();
        let nodos = HashMap::new();
        let threadpool = ThreadPool::new(threads.unwrap_or(10));
        LlmMicroservice {
            user,
            password,
            api_key,
            nodos,
            threadpool,
            logger,
        }
    }

    pub fn send_request(
        request: String,
        original_text: String,
        api_key: String,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent";

        let body = json!({
            "contents": [
                {
                    "parts": [
                { "text": format!(
                    "Sos un asistente que edita un documento colaborativo.\n\
                    Texto original:\n\"{original_text}\"\n\
                    Instrucción del usuario:\n\"{request}\"\n\
                    Generá una respuesta breve para insertar en el documento.\
                    Responde brevemente y sin caracteres especiales"
                )}
            ]
                }
            ]
        });

        let mut headers = HeaderMap::new();
        headers.insert("x-goog-api-key", HeaderValue::from_str(api_key.as_str())?);
        headers.insert("Content_Type", HeaderValue::from_static("application/json"));

        let response = client.post(url).headers(headers).json(&body).send()?;

        let v: Value = response.json()?;
        let answer = v["candidates"][0]["content"]["parts"][0]["text"]
            .as_str()
            .ok_or("formato inesperado de la respuesta")?
            .to_owned();

        Ok(answer)
    }

    pub fn iniciar(&mut self) -> Result<(), Error> {
        // 1) Cargar direcciones de los nodos masters (usa tu función existente).
        let nodos = cargar_nodos_master();

        if nodos.is_empty() {
            _ = self.logger.send(ErrorEvent(
                "No se encontraron nodos master en la configuración".to_string(),
            ));
            return Err(Error::ConnectionLost);
        }

        // 2) Conectar a cada nodo con handshake y guardarlos.
        for (_id, direccion) in nodos {
            match self.conectar_y_autenticar_nodo(&direccion) {
                Ok(nodo) => {
                    self.nodos.insert(direccion.clone(), nodo.clone());
                    _ = self.logger.send(Event::Information(format!(
                        "Nodo autenticado y registrado: {direccion}"
                    )));
                }
                Err(e) => {
                    _ = self.logger.send(ErrorEvent(format!(
                        "Error conectando nodo '{direccion}': {e:?}"
                    )));
                }
            }
        }

        // 3) Ahora que están todos conectados, suscribirse a 'LLM' en cada uno
        self.subscribe_to_llm_channel()?;

        Ok(())
    }

    fn realizar_handshake(
        stream: &mut TcpStream,
        user: String,
        password: String,
        logger: Sender<Event>,
    ) -> Result<(), Error> {
        let handshake_message = Element::RedisString(format!("HELLO AUTH {user} {password}"));
        match Self::enviar_elemento_estatico(stream, &handshake_message) {
            Some(Element::ErrorType(msg)) => {
                _ = logger.send(ErrorEvent(format!("Error en handshake: {msg}")));
                Err(Error::InvalidCredentials)
            }
            Some(_) => Ok(()),
            None => {
                _ = logger.send(ErrorEvent("Handshake fallido: sin respuesta.".to_string()));
                Err(Error::ConnectionLost)
            }
        }
    }

    fn conectar_y_autenticar_nodo(
        &self,
        direccion: &str,
    ) -> Result<Arc<Mutex<ConexionNodo>>, Error> {
        let mut nodo = ConexionNodo::nuevo(direccion)?;

        // Handshake en stream de comandos
        if let Some(stream) = nodo.stream_comandos.as_mut() {
            LlmMicroservice::realizar_handshake(
                stream,
                self.user.clone(),
                self.password.clone(),
                self.logger.clone(),
            )?;
        } else {
            return Err(Error::ConnectionLost);
        }

        // Handshake en stream de pubsub
        if let Some(stream) = nodo.stream_pubsub.as_mut() {
            LlmMicroservice::realizar_handshake(
                stream,
                self.user.clone(),
                self.password.clone(),
                self.logger.clone(),
            )?;
        } else {
            return Err(Error::ConnectionLost);
        }

        Ok(Arc::new(Mutex::new(nodo)))
    }

    pub fn enviar_elemento_estatico(stream: &mut TcpStream, elemento: &Element) -> Option<Element> {
        let data = serialize_element(elemento);
        if stream.write_all(data.as_bytes()).is_err() {
            return None;
        }

        let mut buffer = [0u8; 1024];
        let n = stream.read(&mut buffer).ok()?;
        let mut datos = buffer[..n].to_vec();
        parse_element(&mut datos).ok()?
    }

    fn split_arguments(payload: &str) -> Option<(&str, &str, &str)> {
        let mut iterator = payload.split('|');
        Some((iterator.next()?, iterator.next()?, iterator.next()?))
    }

    fn subscribe_to_llm_channel(&self) -> Result<(), Error> {
        for (direccion, nodo_arc) in &self.nodos {
            let mut nodo = nodo_arc.lock().map_err(|_| Error::LockPoisoned)?;
            if let Some(stream) = nodo.stream_pubsub.as_mut() {
                _ = self.logger.send(Event::Information(format!(
                    "Intentando suscripción al canal 'LLM' en nodo {direccion}"
                )));
                let cmd = Element::List(vec![
                    Element::RedisString("SUBSCRIBE".into()),
                    Element::RedisString("LLM".into()),
                ]);
                let res = Self::enviar_elemento_estatico(stream, &cmd);
                _ = self.logger.send(Event::Information(format!(
                    "Respuesta a SUBSCRIBE desde nodo {direccion}: {res:?}"
                )));
            } else {
                _ = self.logger.send(ErrorEvent(format!(
                    "Nodo {direccion} sin stream_pubsub disponible"
                )));
            }
        }
        for (direccion, nodo_arc) in &self.nodos {
            _ = self.logger.send(Event::Information(format!(
                "Lanzando hilo de escucha para nodo {direccion}"
            )));

            self.throw_llm_thread(nodo_arc);
        }

        _ = self.logger.send(ErrorEvent(
            "No se pudo suscribir al canal 'LLM' en ningún nodo".to_string(),
        ));
        Err(Error::ConnectionLost)
    }

    fn get_state(
        channel: String,
        node_addresses: Vec<String>,
        user: String,
        password: String,
        logger: Sender<Event>,
    ) -> (Result<String, Error>, Option<ConexionNodo>) {
        for node_address in node_addresses {
            if let Ok(mut node) = ConexionNodo::nuevo(node_address.as_str()) {
                // Handshake en stream de pubsub
                if let Some(stream) = node.stream_pubsub.as_mut() {
                    if let Err(result_handshake) = LlmMicroservice::realizar_handshake(
                        stream,
                        user.clone(),
                        password.clone(),
                        logger.clone(),
                    ) {
                        return (Err(result_handshake), None);
                    }

                    // SUBSCRIBE al canal del documento
                    let cmd = Element::List(vec![
                        Element::RedisString("SUBSCRIBE".into()),
                        Element::RedisString(channel.clone()),
                    ]);
                    _ = logger.send(Event::Information(format!(
                        "Nodo usado para PUBLISH JOIN: {:?}",
                        node.direccion
                    )));
                    _ = logger.send(Event::Information(format!(
                        "Subscribiéndose a canal '{channel}' para obtener STATE"
                    )));
                    Self::enviar_elemento_estatico(stream, &cmd);
                    thread::sleep(Duration::from_millis(200));
                    // Envío de JOIN
                    let cmd_join = Element::List(vec![
                        Element::RedisString("PUBLISH".into()),
                        Element::RedisString(channel.clone()),
                        Element::RedisString(format!("JOIN|{user}")),
                    ]);
                    _ = logger.send(Event::Information(format!(
                        "JOIN enviado con comando: {:?}",
                        cmd_join
                    )));
                    Self::enviar_elemento_estatico(stream, &cmd_join);

                    _ = logger.send(Event::Information("Esperando mensaje STATE...".to_string()));

                    let mut buf = Vec::new();
                    loop {
                        let mut temp_buf = [0u8; 1024];
                        match stream.read(&mut temp_buf) {
                            Ok(0) => {
                                _ = logger.send(ErrorEvent(Error::ConnectionLost.to_string()));
                                break;
                            }
                            Ok(n) => {
                                buf.extend_from_slice(&temp_buf[..n]);
                                match parse_element(&mut buf) {
                                    Ok(Some(msg)) => {
                                        _ = logger.send(Event::Information(format!(
                                            "(STATE) Mensaje recibido: {msg:?}"
                                        )));

                                        match &msg {
                                            Element::List(elems) => {
                                                // Ignorar eco JOIN
                                                if elems.len() >= 3 {
                                                    if let Some(Element::RedisString(payload)) =
                                                        elems.get(2)
                                                    {
                                                        if payload.starts_with("JOIN|") {
                                                            _ = logger.send(Event::Information(
                                                                "Ignorando eco de JOIN propio"
                                                                    .to_string(),
                                                            ));
                                                            continue;
                                                        }
                                                    }
                                                }

                                                if let Some(content) = Self::procesar_mensaje_pubsub(
                                                    &msg,
                                                    logger.clone(),
                                                ) {
                                                    return (Ok(content), Some(node));
                                                }
                                            }
                                            _ => {
                                                _ = logger.send(Event::Information(format!(
                                                    "Ignorando mensaje no tipo List: {msg:?}"
                                                )));
                                                continue;
                                            }
                                        }
                                    }
                                    Ok(None) => {
                                        _ = logger.send(Event::Information(
                                            "Mensaje incompleto, esperando más datos..."
                                                .to_string(),
                                        ));
                                    }
                                    Err(e) => {
                                        _ = logger.send(ErrorEvent(format!(
                                            "Error parseando mensaje {e}"
                                        )));
                                        break;
                                    }
                                }
                            }
                            Err(e) => {
                                _ = logger
                                    .send(ErrorEvent(format!("Error leyendo del stream {e}")));
                                break;
                            }
                        }
                    }
                } else {
                    return (Err(Error::ConnectionLost), None);
                }
            }
        }

        _ = logger.send(ErrorEvent(
            "No se pudo obtener STATE desde ningún nodo".to_string(),
        ));
        (Err(Error::ConnectionLost), None)
    }

    pub fn procesar_mensaje_pubsub(mensaje: &Element, logger: Sender<Event>) -> Option<String> {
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
                return match tipo.as_str() {
                    "message" => {
                        if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(&mensaje) {
                            return Self::interpretar_mensaje(&payload, &canal, logger.clone());
                        } else {
                            _ = logger.send(ErrorEvent(format!(
                                "No se pudo parsear mensaje: {mensaje:?}"
                            )));
                        }
                        None
                    }
                    _ => {
                        _ = logger.send(ErrorEvent(format!(
                            "Tipo de mensaje PubSub desconocido: {mensaje:?}"
                        )));
                        None
                    }
                };
            }
        }
        _ = logger.send(ErrorEvent(format!(
            "Mensaje PubSub con formato inesperado: {mensaje:?}"
        )));

        None
    }

    pub fn interpretar_mensaje(
        mensaje: &str,
        id_local: &str,
        logger: Sender<Event>,
    ) -> Option<String> {
        match MensajeRecibido::parsear(mensaje, id_local) {
            Some(MensajeRecibido::State {
                contenido,
                usuarios: _,
                tipo_documento,
                request_id: _,
            }) => match tipo_documento {
                TipoDocumento::Texto => Some(contenido.to_string()),
                TipoDocumento::Planilla => {
                    _ = logger.send(Event::Information(format!(
                        "📄 Se recibió una planilla (no se procesa): '{mensaje}'"
                    )));
                    None
                }
            },
            Some(_) => {
                _ = logger.send(Event::Information(format!(
                    "ℹ️ Mensaje recibido no es STATE: '{mensaje}'"
                )));
                None
            }
            None => {
                _ = logger.send(Event::Important(format!(
                    "❌ Mensaje no reconocido o ignorado: '{mensaje}'"
                )));
                None
            }
        }
    }

    fn publish_and_leave(
        connection: ConexionNodo,
        channel: String,
        coordinates: String,
        content: String,
        user: String,
    ) {
        let cmd = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(channel.clone()),
            Element::RedisString(format!("EDIT|{coordinates}|{content}|{user}")),
        ]);
        if let Some(mut stream) = connection.stream_pubsub {
            let data = serialize_element(&cmd);
            match stream
                .write_all(data.as_bytes())
                .map_err(|_| Error::ConnectionLost)
            {
                Ok(_) => {
                    let command = Element::List(vec![
                        Element::RedisString("PUBLISH".into()),
                        Element::RedisString(channel),
                        Element::RedisString(format!("LEAVE|{user}")),
                    ]);
                    let data = serialize_element(&command);
                    _ = stream.write_all(data.as_bytes())
                }
                Err(_) => eprintln!("[WARN] could not send publish"),
            }
        }
    }

    pub fn get_substring(s: &str, start: usize, end: usize) -> Result<&str, Error> {
        // Encuentra el byte inicial del carácter `start`

        if start != end {
            let start_byte = s.char_indices().nth(start).map(|(i, _)| i);

            match start_byte {
                Some(start_byte) => {
                    // Byte del carácter `end` (exclusivo) o fin de la cadena
                    let end_byte = s
                        .char_indices()
                        .nth(end)
                        .map(|(i, _)| i)
                        .unwrap_or_else(|| s.len());

                    Ok(&s[start_byte..end_byte])
                }
                None => Err(Error::StringCouldntBeParsed),
            }
        } else {
            Ok("")
        }
    }

    fn get_coordinates(coordinates: String) -> Result<(usize, usize), Error> {
        if let Some((start, finish)) = coordinates.split_once(':') {
            let start: usize = match start.parse() {
                Ok(num) => num,
                Err(_) => return Err(Error::StringCouldntBeParsed),
            };
            let finish: usize = match finish.parse() {
                Ok(num) => num,
                Err(_) => return Err(Error::StringCouldntBeParsed),
            };

            Ok((start, finish))
        } else {
            Err(Error::StringCouldntBeParsed)
        }
    }

    fn throw_llm_thread(&self, nodo: &Arc<Mutex<ConexionNodo>>) {
        let mut guard = match nodo.lock() {
            Ok(g) => g,
            Err(_) => {
                _ = self
                    .logger
                    .send(ErrorEvent("[LLM] 🔒 Error al bloquear el nodo".to_string()));
                return;
            }
        };

        let stream = match guard.stream_pubsub.as_mut() {
            Some(s) => s,
            None => {
                _ = self.logger.send(ErrorEvent(
                    "[LLM] 🚫 Nodo sin stream_pubsub disponible".to_string(),
                ));
                return;
            }
        };

        _ = self.logger.send(Event::Information(
            "[LLM] 🛰️ Hilo de escucha iniciado".to_string(),
        ));

        let mut buf = Vec::<u8>::new();
        loop {
            let mut tmp = [0u8; 1024];
            match stream.read(&mut tmp) {
                Ok(0) => {
                    _ = self.logger.send(ErrorEvent(
                        "[LLM] ❌ Conexión cerrada en listener".to_string(),
                    ));
                    break;
                }
                Ok(n) => {
                    _ = self.logger.send(Event::Information(format!(
                        "[LLM] 📥 Buffer leído: {} bytes",
                        n
                    )));
                    buf.extend_from_slice(&tmp[..n]);

                    if let Ok(Some(msg)) = parse_element(&mut buf) {
                        _ = self.logger.send(Event::Information(format!(
                            "[LLM] 📩 Mensaje recibido: {msg:?}"
                        )));

                        if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(&msg) {
                            _ = self.logger.send(Event::Information(format!(
                                "[LLM] 🎯 Canal: '{canal}', Payload: '{payload}'"
                            )));

                            if let Some((dest, prompt, coordinates)) =
                                Self::split_arguments(&payload)
                            {
                                _ = self.logger.send(Event::Information(format!(
                                    "[LLM] 📨 Mensaje en canal '{canal}': {payload}"
                                )));

                                if canal != "LLM" {
                                    _ = self.logger.send(Event::Information(
                                        " Ignorando mensaje porque canal no es 'LLM'".to_string(),
                                    ));
                                    continue;
                                }

                                let destination = dest.to_owned();
                                let prompt = prompt.to_owned();
                                let coordinates = coordinates.to_owned();
                                let (start_coordinate, finish_coordinate) =
                                    match LlmMicroservice::get_coordinates(coordinates.clone()) {
                                        Ok(coordinates) => coordinates,
                                        Err(error) => {
                                            _ = self.logger.send(ErrorEvent(error.to_string()));
                                            continue;
                                        }
                                    };

                                _ = self.logger.send(Event::Information(format!(
                                    "[LLM] ✏️ Prompt: '{prompt}'"
                                )));
                                _ = self.logger.send(Event::Information(format!(
                                    "[LLM] 📌 Coordenadas: '{coordinates}' en doc '{destination}'"
                                )));

                                let node_addresses =
                                    self.nodos.keys().cloned().collect::<Vec<String>>();
                                let user = self.user.clone();
                                let password = self.password.clone();
                                let api_key = self.api_key.clone();
                                let logger = self.logger.clone();

                                self.threadpool.execute(move || {
                                    match LlmMicroservice::get_state(
                                        destination.clone(),
                                        node_addresses,
                                        user.clone(),
                                        password.clone(),
                                        logger.clone(),
                                    ) {
                                        (Ok(state), Some(connection)) => {
                                            _ = logger.send(Event::Information(format!(
                                                "[LLM] 📄 STATE obtenido: {state}"
                                            )));
                                            match LlmMicroservice::get_substring(state.as_str(),start_coordinate,finish_coordinate){
                                                Ok(selected_text) => {
                                                    _ = logger.send(Event::Information(format!("Substring obtenido: {selected_text}")));
                                                    match LlmMicroservice::send_request(
                                                        prompt.clone(),
                                                        selected_text.to_string(),
                                                        api_key,
                                                    ) {
                                                        Ok(response) => {
                                                            _ = logger.send(Event::Information(format!(
                                                                "Respuesta generada: {response}"
                                                            )));
                                                            LlmMicroservice::publish_and_leave(
                                                                connection,
                                                                destination,
                                                                coordinates,
                                                                response,
                                                                user,
                                                            );
                                                        }
                                                        Err(error) => {
                                                            _ = logger.send(ErrorEvent(format!(
                                                                "Error al generar respuesta IA: {error}"
                                                            )));
                                                        }
                                                    }
                                                },
                                                Err(error) => {_ = logger.send(ErrorEvent(error.to_string()));}
                                            }
                                        }
                                        (Err(e), _) => {
                                            _ = logger.send(ErrorEvent(format!(
                                                "Error al obtener STATE: {e}"
                                            )));
                                        }
                                        (Ok(_), None) => unreachable!(),
                                    }
                                });
                            }
                        }
                    }
                }
                Err(e) => {
                    _ = self
                        .logger
                        .send(ErrorEvent(format!("Error de lectura del stream: {e}")));
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_request() {
        let llm_microservice = LlmMicroservice::new(
            "set_key_here".to_string(),
            None,
            "/dev/null".to_string(),
            false,
        );
        let api_key = llm_microservice.api_key.clone();
        let response = LlmMicroservice::send_request(
            "responde al texto original brevemente".to_string(),
            "hola".to_string(),
            api_key,
        )
        .unwrap();

        println!("{}", response);
        assert_ne!(response.len(), 0);
    }

    #[test]
    fn test_slicing() {
        let string = "hello world";
        let substring_hello = LlmMicroservice::get_substring(string, 0, 5).unwrap();
        let substring_world = LlmMicroservice::get_substring(string, 6, 11).unwrap();

        assert_eq!(substring_hello, "hello");
        assert_eq!(substring_world, "world");
    }
}
