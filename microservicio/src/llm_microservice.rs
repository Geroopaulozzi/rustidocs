use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue};
use common::threadpool::ThreadPool;
use serde_json::{json,Value};
use common::conexion_nodo::ConexionNodo;
use common::element::Element;
use common::errors::Error;
use common::nodo_utils::cargar_nodos_master;
use common::parser::{extraer_canal_y_mensaje_pubsub, parse_element};
use common::serializer::serialize_element;

struct llm_microservice{
    user: String,
    password: String,
    api_key: String,
    pub nodos: HashMap<String, Arc<Mutex<ConexionNodo>>>,
    client: Client,
    threadpool: ThreadPool,
}

impl llm_microservice {
    pub fn new(api_key: String, threads: Option<usize>) -> llm_microservice {
        let user = "camel_case".to_string();
        let password = "camel_case".to_string();
        let nodos = HashMap::new();
        let client = Client::new();
        let threadpool = ThreadPool::new(threads.unwrap_or(10));
        llm_microservice{
            user,
            password,
            api_key: api_key,
            nodos,
            client,
            threadpool
        }
        
    }


    pub fn send_request(&self, request: String, original_text: String) -> Result<String, Box<dyn std::error::Error>> {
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
        headers.insert("x-goog-api-key", HeaderValue::from_str(&self.api_key)?);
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

    fn throw_llm_thread(&self, nodo: Arc<Mutex<ConexionNodo>>) {
        std::thread::spawn(move || {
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
                                    let original = original.to_owned();
                                    let nodo_clon = Arc::clone(&nodo);

                                    
                                    self.threadpool.execute(move || {
                                        match self.send_request(prompt.to_string(), original.to_string()) {
                                            Ok(response) => Self::publicar(&nodo_clon, &destination, &response),
                                            Err(error) => eprintln!("[LLM] Error proveedor IA: {}", error),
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
        });
    }

    
}



#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_request() {

        let llm_microservice = llm_microservice::new("set_key_here".to_string(), None);

        let response = llm_microservice.send_request("responde al texto original brevemente".to_string(),"hola".to_string()).unwrap();

        println!("{}", response);
        assert_ne!(response.len(), 0);
    }


}