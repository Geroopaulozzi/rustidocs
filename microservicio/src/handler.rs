use common::cliente_redis::{ClienteRedis};
use common::element::Element;
use common::parser::parse_element;
use std::io::{Read, Write};
use std::io::{self, Result};
use std::thread;
use std::time::Duration;
use common::mensaje::MensajeRecibido;
use std::sync::{Arc, Mutex};
use common::interprete::Interpretable;
use std::net::TcpStream;

pub struct Microservicio {
    pub cliente: ClienteRedis,
}

impl Microservicio {
    pub fn nuevo() -> Self {
        Self {
            cliente: ClienteRedis::nuevo(),
        }
    }

    pub fn iniciar(&mut self) {
        let nodo_id = "nodo1";
        let direccion = "127.0.0.1:6379";
        let canal_control = "canal_control";

        println!("[DEBUG] Conectando al nodo '{}'", direccion);
        self.cliente
            .conectar_a_nodo(nodo_id, direccion)
            .expect("No se pudo conectar al nodo");

        println!("[DEBUG] Suscribiéndose a '{}'", canal_control);
        self.cliente.suscribirse(nodo_id, canal_control);

        let micro = Arc::new(Mutex::new(Self {
            cliente: self.cliente.clone(),
        }));

        Self::lanzar_loop_control(
            nodo_id.to_string(),
            canal_control.to_string(),
            Arc::clone(&micro),
        );

        Self::lanzar_loop_persistencia(Arc::clone(&micro));

        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    }

    fn responder_estado(&self, canal: &str) {
        if let Some(doc) = self.cliente.obtener_estado(canal) {
            let contenido = match &doc.contenido {
                Element::RedisString(t) => t.clone(),
                Element::List(_) => "<planilla>".to_string(),
                _ => "<desconocido>".to_string(),
            };

            let usuarios: Vec<String> = doc.usuarios.iter().cloned().collect();
            let respuesta = format!("STATE|{}|{:?}", contenido, usuarios);

            let _ = self.cliente.publicar(canal, &respuesta);
        }
    }

    fn lanzar_loop_control(
        nodo_id: String,
        _canal: String,
        microservicio: Arc<Mutex<Microservicio>>,
    ) {
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];

            // Intentar obtener el stream
            let stream_result = {
                let cliente = {
                    let guard = microservicio.lock().expect("Lock fallido");
                    guard.cliente.clone()
                };
                Self::obtener_stream(&cliente, &nodo_id)
            };

            let mut stream = match stream_result {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[ERROR] No se pudo obtener el stream: {}", e);
                    return;
                }
            };

            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buffer.extend_from_slice(&tmp[..n]);

                        while let Ok(Some(elem)) = parse_element(&mut buffer) {
                            println!("[DEBUG] Mensaje recibido: {:?}", elem);

                            if let Element::List(parts) = elem {
                                if parts.len() == 3 {
                                    if let Element::RedisString(payload) = &parts[2] {
                                        println!("[DEBUG] Payload recibido: '{}'", payload);

                                        if let Some(doc_id) = payload.strip_prefix("NUEVO|") {
                                            println!("[DEBUG] Documento nuevo detectado: '{}'", doc_id);

                                            if let Ok(micro) = microservicio.lock() {
                                                micro.manejar_nuevo_documento(&nodo_id, doc_id);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[ERROR] Fallo leyendo stream: {}", e);
                        break;
                    }
                }

                thread::sleep(Duration::from_millis(50));
            }
        });
    }
    fn manejar_nuevo_documento(&self, nodo_id: &str, canal: &str) {
        if !self.cliente.documentos.contains_key(canal) {
            let mut cliente = self.cliente.clone();
            cliente.suscribirse(nodo_id, canal);
            cliente.suscribirse(nodo_id, "canal_control"); // línea corregida

            let micro = Arc::new(Mutex::new(Self {
                cliente: cliente.clone(),
            }));

            Self::lanzar_loop_documento(micro, nodo_id.to_string(), canal.to_string());
        } else {
            println!("[DEBUG] Documento '{}' ya estaba registrado", canal);
        }
    }


    fn lanzar_loop_documento(microservicio: Arc<Mutex<Microservicio>>, nodo_id: String, canal: String) {
        let nodo_id_clon = nodo_id.clone();
        let canal_clon = canal.clone();

        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];
            let cliente = {
                let guard = microservicio.lock().unwrap();
                guard.cliente.clone()
            };
            let mut stream = match Self::obtener_stream(&cliente, &nodo_id_clon) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[ERROR] No se pudo obtener el stream: {}", e);
                    return;
                }
            };

            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buffer.extend_from_slice(&tmp[..n]);

                        while let Ok(Some(elem)) = parse_element(&mut buffer) {
                            if let Element::List(parts) = elem {
                                if parts.len() == 3 {
                                    if let Element::RedisString(payload) = &parts[2] {
                                        if let Ok(mut ms) = microservicio.lock() {
                                            ms.interpretar_mensaje(&canal_clon, payload);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[ERROR] Error en stream del canal '{}': {}", canal_clon, e);
                        break;
                    }
                }

                thread::sleep(Duration::from_millis(50));
            }
        });
    }

    fn lanzar_loop_persistencia(micro: Arc<Mutex<Microservicio>>) {
        thread::spawn(move || loop {
            let cliente = micro.lock().unwrap();
            for (canal, doc) in &cliente.cliente.documentos {
                if let Element::RedisString(texto) = &doc.contenido {
                    let cmd = format!("SET {} {}\r\n", canal, texto);
                    for nodo_arc in cliente.cliente.nodos.values() {
                        if let Ok(mut nodo) = nodo_arc.lock() {
                            if let Some(stream) = nodo.stream.as_mut() {
                                let _ = stream.write_all(cmd.as_bytes());
                                println!("[DEBUG] Persistido '{}': '{}'", canal, texto);
                            }
                        }
                    }
                }
            }
            drop(cliente); // liberar el lock antes de dormir
            thread::sleep(Duration::from_secs(30));
        });
    }


    fn obtener_stream(cliente: &ClienteRedis, nodo_id: &str) -> Result<TcpStream> {
        cliente
            .nodos
            .get(nodo_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Nodo no encontrado"))?
            .lock()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "Fallo el lock del nodo"))?
            .stream
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "Stream no conectado"))?
            .try_clone()
    }
}

impl Interpretable for Microservicio {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        if let Some(msg) = MensajeRecibido::parsear(mensaje) {
            match msg {
                MensajeRecibido::Join { usuario } => {
                    if !self.cliente.documentos.contains_key(canal) {
                        self.cliente.suscribirse_a_documento(canal);
                    }
                    self.cliente.agregar_usuario(canal, &usuario);
                    self.responder_estado(canal);
                }
                MensajeRecibido::Edit {
                    inicio,
                    fin,
                    contenido,
                } => {
                    self.cliente.actualizar_contenido_parcial(canal, inicio, fin, &contenido);
                }
                MensajeRecibido::State { .. } => {
                    // ignorar
                }
            }
        }
    }
}



#[test]
fn test_join_envia_state() {
    let mut ms = Microservicio::nuevo();
    let canal = "doc_prueba";
    let usuario = "user123";

    // Simular recibir un mensaje JOIN
    let mensaje = format!("JOIN|{}", usuario);
    ms.interpretar_mensaje(canal, &mensaje);

    // Verificar que el documento fue creado
    assert!(ms.cliente.documentos.contains_key(canal));

    let doc = ms.cliente.documentos.get(canal).unwrap();
    assert!(doc.usuarios.contains(usuario));

    // Verificar contenido del documento
    match &doc.contenido {
        Element::RedisString(s) => assert!(s.is_empty()),
        _ => panic!("Esperado RedisString vacío"),
    }
}
