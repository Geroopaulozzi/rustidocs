use common::cliente_redis::{ClienteRedis, ContenidoDocumento};
use common::element::Element;
use common::parser::parse_element;
use common::serializer::serialize_element;
use std::io::{Read, Write};
use std::thread;
use std::time::Duration;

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
        Self::suscribirse(&mut self.cliente, nodo_id, canal_control);
        Self::lanzar_loop_control(self.cliente.clone(), nodo_id.to_string(), canal_control.to_string());
        Self::lanzar_loop_persistencia(self.cliente.clone());
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    }

    fn suscribirse(cliente: &mut ClienteRedis, nodo_id: &str, canal: &str) {
        let sub_cmd = Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString(canal.into()),
        ]);
        let serialized = serialize_element(&sub_cmd);
        println!("[DEBUG] Enviando SUBSCRIBE:\n{}", serialized);

        if let Some(nodo_arc) = cliente.nodos.get(nodo_id) {
            if let Ok(mut nodo) = nodo_arc.lock() {
                if let Some(stream) = nodo.stream.as_mut() {
                    let _ = stream.write_all(serialized.as_bytes());
                }
            }
        }
    }

    fn lanzar_loop_control(cliente: ClienteRedis, nodo_id: String, canal: String) {
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];
            let mut stream = Self::obtener_stream(&cliente, &nodo_id);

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
                                            Self::manejar_nuevo_documento(&cliente, &nodo_id, doc_id);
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

    fn manejar_nuevo_documento(cliente: &ClienteRedis, nodo_id: &str, canal: &str) {
        if !cliente.documentos.contains_key(canal) {
            let mut cliente = cliente.clone();
            cliente.suscribirse_a_documento(canal);
            Self::suscribirse(&mut cliente, nodo_id, canal);
            Self::lanzar_loop_documento(cliente, nodo_id.to_string(), canal.to_string());
        } else {
            println!("[DEBUG] Documento '{}' ya estaba registrado", canal);
        }
    }

    fn lanzar_loop_documento(cliente: ClienteRedis, nodo_id: String, canal: String) {
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];
            let mut stream = Self::obtener_stream(&cliente, &nodo_id);

            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buffer.extend_from_slice(&tmp[..n]);

                        while let Ok(Some(elem)) = parse_element(&mut buffer) {

                            if let Element::List(parts) = elem {
                                if parts.len() == 3 {
                                    if let Element::RedisString(payload) = &parts[2] {
                                        Self::manejar_mensaje_documento(&cliente, &canal, payload);
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!("[ERROR] Error en stream del canal '{}': {}", canal, e);
                        break;
                    }
                }

                thread::sleep(Duration::from_millis(50));
            }
        });
    }

    fn manejar_mensaje_documento(cliente: &ClienteRedis, canal: &str, payload: &str) {
        let mut cliente = cliente.clone();
        cliente.manejar_mensaje(canal, payload);

        if payload.starts_with("JOIN|") {
            if let Some(doc) = cliente.obtener_estado(canal) {
                let contenido = match &doc.contenido {
                    ContenidoDocumento::Texto(t) => t.clone(),
                    _ => "<planilla>".to_string(),
                };
                let usuarios: Vec<String> = doc.usuarios.iter().cloned().collect();
                let respuesta = format!("STATE|{}|{:?}", contenido, usuarios);
                let _ = cliente.publicar(canal, &respuesta);
            } else {
                println!("[WARN] No se encontró documento '{}' para responder STATE", canal);
            }
        }
    }

    fn lanzar_loop_persistencia(cliente: ClienteRedis) {
        thread::spawn(move || loop {
            for (canal, doc) in &cliente.documentos {
                if let ContenidoDocumento::Texto(texto) = &doc.contenido {
                    let cmd = format!("SET {} {}\r\n", canal, texto);
                    for (_id, nodo_arc) in &cliente.nodos {
                        if let Ok(mut nodo) = nodo_arc.lock() {
                            if let Some(stream) = nodo.stream.as_mut() {
                                let _ = stream.write_all(cmd.as_bytes());
                                println!("[DEBUG] Persistido '{}': '{}'", canal, texto);
                            }
                        }
                    }
                }
            }
            thread::sleep(Duration::from_secs(30));
        });
    }

    fn obtener_stream(cliente: &ClienteRedis, nodo_id: &str) -> std::net::TcpStream {
        cliente.nodos
            .get(nodo_id)
            .and_then(|a| a.lock().ok())
            .and_then(|n| n.stream.as_ref().and_then(|s| s.try_clone().ok()))
            .expect("No se pudo clonar el stream")
    }
}

#[test]
fn test_join_dispara_state() {
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;
    use std::io::{Read, Write};

    let listener = TcpListener::bind("127.0.0.1:6379").expect("Puerto ocupado");

    // Canal para capturar los mensajes publicados
    let published = Arc::new(Mutex::new(Vec::new()));
    let published_clon = published.clone();

    thread::spawn(move || {
        for stream in listener.incoming() {
            if let Ok(mut stream) = stream {
                let mut buf = [0u8; 512];
                let mut recibido = String::new();

                loop {
                    let n = stream.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    let msg = String::from_utf8_lossy(&buf[..n]);
                    recibido.push_str(&msg);

                    if recibido.contains("PING") {
                        let _ = stream.write_all(b"+PONG\r\n");
                    }

                    if recibido.contains("SUBSCRIBE\r\ncanal_control") {
                        let nuevo = "*3\r\n$7\r\nmessage\r\n$14\r\ncanal_control\r\n$17\r\nNUEVO|doc123\r\n";
                        let _ = stream.write_all(nuevo.as_bytes());
                        recibido.clear();
                    }

                    if recibido.contains("SUBSCRIBE\r\ndoc123") {
                        let join = "*3\r\n$7\r\nmessage\r\n$6\r\ndoc123\r\n$10\r\nJOIN|tania\r\n";
                        let _ = stream.write_all(join.as_bytes());
                        recibido.clear();
                    }

                    // Captura cualquier SET doc123 ...
                    if recibido.starts_with("SET doc123") || recibido.contains("STATE|") {
                        let mut pub_vec = published_clon.lock().unwrap();
                        pub_vec.push(recibido.clone());
                        break;
                    }
                }
            }
        }
    });

    // Ejecutamos el microservicio
    let mut micro = super::Microservicio::nuevo();
    micro.iniciar();

    // Esperamos el mensaje publicado
    for i in 0..50 {
        let pub_msgs = published.lock().unwrap();
        for linea in pub_msgs.iter() {
            if linea.contains("STATE|") && linea.contains("tania") {
                println!("[TEST] Mensaje STATE detectado: {}", linea);
                return;
            }
        }
        drop(pub_msgs);
        println!("[TEST] Esperando intento {}...", i);
        thread::sleep(Duration::from_millis(100));
    }

    panic!("No se recibió el mensaje STATE esperado");
}


