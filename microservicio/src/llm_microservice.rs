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
use common::parser::parse_element;
use common::serializer::serialize_element;

struct llm_microservice{
    user: String,
    password: String,
    api_key: String,
    threadpool: ThreadPool,
}

impl llm_microservice {
    pub fn new(api_key: String, threads: Option<usize>) -> llm_microservice {
        let user = "camel_case".to_string();
        let password = "camel_case".to_string();
        let threadpool = ThreadPool::new(threads.unwrap_or(10));
        llm_microservice{
            user,
            password,
            api_key: api_key,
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
                    eprintln!(
                        "[Microservicio] Error conectando nodo '{}': {:?}",
                        direccion, e
                    );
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

    fn lanzar_hilo_escucha_ai(&self, nodo: Arc<Mutex<ConexionNodo>>) {
        std::thread::spawn(move || {
            let mut nodo_guard = nodo.lock().unwrap();
            let stream = nodo_guard.stream_pubsub.as_mut().unwrap();

            // Suscribirse al canal "canal_ai"
            let comando = Element::List(vec![
                Element::RedisString("SUBSCRIBE".into()),
                Element::RedisString("LLM".into()),
            ]);
            llm_microservice::enviar_elemento_estatico(stream, &comando);

            let mut buf = Vec::new();
            loop {
                let mut temp_buf = [0u8; 1024];
                match stream.read(&mut temp_buf) {
                    Ok(n) if n > 0 => {
                        buf.extend_from_slice(&temp_buf[..n]);
                        if let Ok(Some(msg)) = parse_element(&mut buf) {
                            if let Some((_canal, payload)) = extraer_canal_y_mensaje_pubsub(&msg) {
                                // Separar por '|'
                                let partes: Vec<&str> = payload.split('|').collect();
                                if partes.len() == 3 {
                                    let canal_origen = partes[0].trim();
                                    let prompt = partes[1].trim();
                                    let texto_original = partes[2].trim();
                                    // Aquí llamas a la función de IA:
                                    let resultado = self.send_request(prompt, texto_original).unwrap();
                                    // Envías el resultado al canal_origen
                                    Microservicio::publicar_mensaje(stream, canal_origen, &resultado);
                                } else {
                                    eprintln!("Formato incorrecto: {}", payload);
                                }
                            }
                        }
                    }
                    Ok(_) => break,
                    Err(e) => {
                        eprintln!("Error leyendo del stream: {}", e);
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