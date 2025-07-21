use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue};
use common::threadpool::ThreadPool;
use serde_json::{json,Value};
use common::conexion_nodo::ConexionNodo;
use common::documento::{TipoDocumento};
use common::element::Element;
use common::errors::Error;
use common::mensaje::MensajeRecibido;
use common::nodo_utils::cargar_nodos_master;
use common::parser::{extraer_canal_y_mensaje_pubsub, parse_element};
use common::serializer::serialize_element;

struct LlmMicroservice {
    user: String,
    password: String,
    api_key: String,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
    client: Client,
    threadpool: ThreadPool,
}

impl LlmMicroservice {
    pub fn new(api_key: String, threads: Option<usize>) -> LlmMicroservice {
        let user = "camel_case".to_string();
        let password = "camel_case".to_string();
        let nodos = HashMap::new();
        let client = Client::new();
        let threadpool = ThreadPool::new(threads.unwrap_or(10));
        LlmMicroservice {
            user,
            password,
            api_key,
            nodos,
            client,
            threadpool
        }
        
    }

    fn generar_id() -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("cliente-{}", nanos)
    }


    pub fn send_request(request: String, original_text: String, api_key: String) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent";

        let body = json!({
        "contents": [
            {
                "parts": [
                    { "text": format!("original text: '{}' request: '{}'", original_text, request) }
                ]
            }
        ]
    });

        let mut headers = HeaderMap::new();
        headers.insert("x-goog-api-key", HeaderValue::from_str(api_key.as_str())?);
        headers.insert("Content_Type", HeaderValue::from_static("application/json"));

        let response = client
            .post(url)
            .headers(headers)
            .json(&body)
            .send()?;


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
            eprintln!("[LLM] No se encontraron nodos master en la configuración");
            return Err(Error::ConnectionLost);
        }

        // 2) Conectar a cada nodo con handshake.
        for (_id, direccion) in nodos {
            match self.conectar_y_autenticar_nodo(&direccion) {
                Ok(nodo) => {
                    self.nodos.insert(direccion.clone(), nodo.clone());
                    self.subscribe_to_llm_channel()?;
                }
                Err(e) => {
                    eprintln!(
                        "[LLM] Error conectando nodo '{}': {:?}",
                        direccion, e
                    );
                }
            }
        }
        

        Ok(())
    }
    fn realizar_handshake(stream: &mut TcpStream, user: String, password: String) -> Result<(), Error> {
        let handshake_message =
            Element::RedisString(format!("HELLO AUTH {} {}", user, password));
        match Self::enviar_elemento_estatico(stream, &handshake_message) {
            Some(Element::ErrorType(msg)) => {
                eprintln!("[Microservicio] Error en handshake: {}", msg);
                Err(Error::InvalidCredentials)
            }
            Some(_) => Ok(()),
            None => {
                eprintln!("[Microservicio] Handshake fallido: sin respuesta");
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
            LlmMicroservice::realizar_handshake(stream, self.user.clone(), self.password.clone())?;
        } else {
            return Err(Error::ConnectionLost);
        }

        // Handshake en stream de pubsub
        if let Some(stream) = nodo.stream_pubsub.as_mut() {
            LlmMicroservice::realizar_handshake(stream, self.user.clone(), self.password.clone())?;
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
        for nodo_arc in self.nodos.values() {
            let mut nodo = nodo_arc.lock().map_err(|_| Error::LockPoisoned)?;
            if let Some(stream) = nodo.stream_pubsub.as_mut() {
                let cmd = Element::List(vec![
                    Element::RedisString("SUBSCRIBE".into()),
                    Element::RedisString("LLM".into()),
                ]);
                Self::enviar_elemento_estatico(stream, &cmd);
                self.throw_llm_thread(Arc::clone(nodo_arc));
            }
        }
        Ok(())
    }
    
    fn get_state(channel: String, node_addresses: Vec<String>, user: String, password: String) -> (Result<String, Error>, Option<ConexionNodo>) {
        for node_address in node_addresses {
            if let Ok(mut node) = ConexionNodo::nuevo(node_address.as_str()){
                
                // Handshake en stream de pubsub
                if let Some(stream) = node.stream_pubsub.as_mut() {
                    let result_handshake = LlmMicroservice::realizar_handshake(stream, user.clone(), password.clone());
                    if result_handshake.is_err() {
                        return (Err(result_handshake.unwrap_err()), None);
                    }
                    let cmd = Element::List(vec![
                        Element::RedisString("SUBSCRIBE".into()),
                        Element::RedisString(channel.clone()),
                    ]);
                    Self::enviar_elemento_estatico(stream, &cmd);


                    let cmd_join = Element::List(vec![
                        Element::RedisString("PUBLISH".into()),
                        Element::RedisString(channel.clone()),
                        Element::RedisString(format!("JOIN|{}", user)),
                    ]);
                    
                    Self::enviar_elemento_estatico(stream, &cmd_join);
                    let mut buf = Vec::new();
                    loop {

                        let mut temp_buf = [0u8; 1024];
                        match stream.read(&mut temp_buf) {
                            Ok(0) => {
                                eprintln!("[INFO] Conexión cerrada en ");
                                break;
                            }
                            Ok(n) => {
                                buf.extend_from_slice(&temp_buf[..n]);
                                match parse_element(&mut buf) {
                                    Ok(Some(msg)) => {
                                        

                                        if let Some(content) = Self::procesar_mensaje_pubsub(
                                             &msg
                                        ){
                                            return (Ok(content),Some(node));
                                        }
                                    }
                                    Ok(None) => { /* mensaje incompleto, seguir leyendo */ }
                                    Err(e) => {
                                        eprintln!(
                                            "[ERROR] Error parseando mensaje {}",
                                            e
                                        );
                                        break;
                                    }
                                }
                            }
                            Err(e) => {
                                eprintln!("[ERROR] Error leyendo del stream {}", e);
                                break;
                            }
                        }
                    }
                    
                } else {
                    return (Err(Error::ConnectionLost),None);
                }
                
            }
        }
        (Err(Error::ConnectionLost), None)
        
        
    }

    pub fn publicar_mensaje_estatico(
        nodo: &mut ConexionNodo,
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
            

            let stream = nodo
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
        
        if respuesta.is_none(){
            return Err(Error::ConnectionLost);
        }
        

        Ok(())
    }
    

    pub fn procesar_mensaje_pubsub(
        mensaje: &Element,
    ) -> Option<String> {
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
                    "message" => {
                        if let Some((canal, payload)) = extraer_canal_y_mensaje_pubsub(&mensaje) {
                            return Self::interpretar_mensaje(
                                &canal, &payload
                            );
                        } else {
                            eprintln!(
                                "[WARN] ❗ No se pudo parsear mensaje: {:?}",
                                mensaje
                            );
                        }
                        return None;
                    }
                    _ => {
                        eprintln!(
                            "[WARN] ❗ Tipo de mensaje PubSub desconocido: {:?}",
                           mensaje
                        );
                        return None;
                    }
                }
            }
        }

        eprintln!(
            "[WARN] ❗ Mensaje PubSub con formato inesperado: {:?}",
             mensaje
        );
        None
    }

    pub fn interpretar_mensaje(
        mensaje: &str,
        direccion: &str,
    ) -> Option<String> {
        if let Some(msg) = MensajeRecibido::parsear(mensaje, "TODO_ID") {
            match msg {
                
                MensajeRecibido::State {
                    contenido,
                    usuarios: _usuarios,
                    tipo_documento,
                } => {
                    match tipo_documento{
                        TipoDocumento::Texto => {
                            Some(contenido)
                        },
                        TipoDocumento::Planilla =>{
                            eprintln!(
                                "[DEBUG] Se envio una planilla en '{}': '{}'",
                                direccion, mensaje
                            );
                            None  
                        } 
                    }},
                
                _ => None
            }
        } else {
            eprintln!(
                "[DEBUG] Mensaje no reconocido o ignorado en '{}': '{}'",
                direccion, mensaje
            );
            None
        }
    }
    
    fn publish( connection: ConexionNodo,channel: String, coordinates: String, content: String, user: String){
        let cmd = Element::List(vec![
            Element::RedisString("PUBLISH".into()),
            Element::RedisString(channel.clone()),
            Element::RedisString(format!("EDIT|{}|{}|{}", coordinates,content,user)),
        ]);
        if let Some(mut stream) = connection.stream_pubsub{
            let data = serialize_element(&cmd);
            match stream
                .write_all(data.as_bytes())
                .map_err(|_| Error::ConnectionLost){
                Ok(_) => (),
                Err(_) => eprintln!("[WARN] could not send publish"),
            }
        }





    }

    fn throw_llm_thread(&self, nodo: Arc<Mutex<ConexionNodo>>) {
        
            let mut guard = match nodo.lock() {
                Ok(g) => g,
                Err(_) => {
                    eprintln!("[LLM] {}", Error::LockPoisoned);
                    return;
                }
            };
            let stream = match guard.stream_pubsub.as_mut() {
                Some(s) => s,
                None => {
                    eprintln!("[LLM] stream_pubsub: {}", Error::LockPoisoned);
                    return;
                }
            };

            let mut buf = Vec::<u8>::new();
            loop {
                let mut tmp = [0u8; 1024];
                match stream.read(&mut tmp) {
                    Ok(0) => {
                        eprintln!("[LLM] Conexión cerrada en listener");
                        break;
                    }
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if let Ok(Some(msg)) = parse_element(&mut buf) {
                            if let Some((_canal, payload)) = extraer_canal_y_mensaje_pubsub(&msg) {
                                if let Some((dest, prompt, original)) = Self::split_arguments(&payload) {
                                    let destination = dest.to_owned();
                                    let prompt = prompt.to_owned();
                                    let coordinates = original.to_owned();
                                    let node_addresses = self.nodos.keys().cloned().collect::<Vec<String>>();
                                    let user = self.user.clone();
                                    let password = self.password.clone();
                                    let api_key = self.api_key.clone();


                                    
                                    self.threadpool.execute(move || {
                                        match LlmMicroservice::get_state(destination.clone(), node_addresses, user.clone(), password){
                                            (Ok(state), Some(connection)) => {
                                                match LlmMicroservice::send_request(prompt.to_string(), state, api_key) {
                                                    Ok(response) => LlmMicroservice::publish(connection, destination, coordinates, response, user),
                                                    Err(error) => eprintln!("[LLM] Error proveedor IA: {}", error),
                                                }    
                                            },
                                            (Err(e),_) => eprintln!("[LLM] Error reconocido: {}", e),
                                            (Ok(_), None) => todo!(),
                                            
                                            
                                        }
                                        
                                        
                                    });
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[LLM] Error de lectura en listener: {}", e);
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

        let llm_microservice = LlmMicroservice::new("set_key_here".to_string(), None);
        let api_key = llm_microservice.api_key.clone();
        let response = LlmMicroservice::send_request("responde al texto original brevemente".to_string(), "hola".to_string(), api_key).unwrap();

        println!("{}", response);
        assert_ne!(response.len(), 0);
    }


}