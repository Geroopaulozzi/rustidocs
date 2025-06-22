use common::cliente_redis::ClienteRedis;
use common::element::Element;
use common::interprete::Interpretable;
use common::mensaje::MensajeRecibido;
use common::nodo_utils::cargar_nodos_master;
use common::parser::parse_element;
use std::io::{self, Result};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Clone)]
pub struct Microservicio {
    pub cliente: Arc<Mutex<ClienteRedis>>,
}

impl Microservicio {
    pub fn nuevo() -> Self {
        Self {
            cliente: Arc::new(Mutex::new(ClienteRedis::nuevo())),
        }
    }

    pub fn iniciar(&mut self) {
        let masters = cargar_nodos_master();
        if masters.is_empty() {
            eprintln!("[ERROR] No se detectaron nodos master");
            return;
        }

        let micro = Arc::new(Mutex::new(Self {
            cliente: Arc::clone(&self.cliente),
        }));

        for (id_nodo, direccion) in masters {
            let canal = "canal_control";
            println!("[DEBUG] Conectando al nodo '{}'", direccion);

            let cliente_ok = if let Ok(mut cliente) = self.cliente.lock() {
                if cliente.conectar_a_nodo(&direccion) {
                    if cliente.nodo_actual.is_none() {
                        if let Some(nodo) = cliente.nodos.get(&direccion) {
                            cliente.nodo_actual = Some(Arc::clone(nodo));
                        }
                    }
                    true // <- devolvemos true explícitamente
                } else {
                    false
                }
            } else {
                eprintln!("[ERROR] No se pudo obtener lock del cliente");
                false
            };

            if !cliente_ok {
                eprintln!("[ERROR] No se pudo conectar al nodo {}", direccion);
                continue;
            }

            println!("[DEBUG] Suscribiéndose a '{}'", canal);
            let (tx, rx) = std::sync::mpsc::channel();
            if !ClienteRedis::suscribirse_a_canal(&direccion, canal, tx) {
                eprintln!("[ERROR] Falló la suscripción a canal_control en {}", direccion);
                continue;
            }

            // Hilo para imprimir mensajes de canal_control (opcional)
            let id_clone = id_nodo.clone();
            thread::spawn(move || {
                while let Ok((canal, mensaje)) = rx.recv() {
                    println!("[CONTROL][{}][{}] {}", id_clone, canal, mensaje);
                }
            });

            // Lanzar loop de control por nodo
            Microservicio::lanzar_loop_control(Arc::clone(&self.cliente), direccion.clone(), canal.to_string(), Arc::clone(&micro));
        }

        // Lanzar loop de persistencia global
        Microservicio::lanzar_loop_persistencia(Arc::clone(&micro));

        // Mantener el microservicio corriendo
        loop {
            thread::sleep(Duration::from_secs(60));
        }
    }


    fn responder_estado(&self, canal: &str) {
        if let Ok(cliente) = self.cliente.lock() {
            if let Some(doc) = cliente.obtener_estado(canal) {
                let contenido = match &doc.contenido {
                    Element::RedisString(t) => t.clone(),
                    Element::List(_) => "<planilla>".to_string(),
                    _ => "<desconocido>".to_string(),
                };

                let usuarios: Vec<String> = doc.usuarios.iter().cloned().collect();
                let respuesta = format!("STATE|{}|{:?}", contenido, usuarios);

                // Liberamos el lock antes de volver a usar el cliente (buena práctica)
                drop(cliente);

                if let Ok(mut cliente) = self.cliente.lock() {
                    let _ = cliente.publicar_mensaje(canal, &respuesta);
                } else {
                    eprintln!("[ERROR] No se pudo lockear el cliente para enviar mensaje");
                }
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear el cliente para obtener estado");
        }
    }

    pub fn lanzar_loop_control(
        cliente: Arc<Mutex<ClienteRedis>>,
        nodo_id: String,
        canal: String,
        microservicio: Arc<Mutex<Microservicio>>,
    ) {
        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];

            // Paso 1: obtener stream_pubsub sin mantener locks
            let arc_cliente = {
                let ms_guard = match microservicio.lock() {
                    Ok(ms) => Arc::clone(&ms.cliente),
                    Err(_) => {
                        eprintln!("[ERROR] No se pudo obtener el lock del microservicio");
                        return;
                    }
                };

                let cliente_guard = match cliente.lock() {
                    Ok(c) => c,
                    Err(_) => {
                        eprintln!("[ERROR] No se pudo lockear el cliente");
                        return;
                    }
                };

                match Self::obtener_stream(&cliente_guard, &nodo_id) {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("[ERROR] No se pudo obtener el stream: {}", e);
                        return;
                    }
                }
            };

            let mut stream = arc_cliente;

            // Paso 2: loop de lectura de mensajes
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break, // conexión cerrada
                    Ok(n) => {
                        buffer.extend_from_slice(&tmp[..n]);

                        while let Ok(Some(elem)) = parse_element(&mut buffer) {
                            if let Element::List(parts) = elem {
                                if parts.len() == 3 {
                                    if let Element::RedisString(payload) = &parts[2] {
                                        if let Some(doc_id) = payload.strip_prefix("NUEVO|") {
                                            println!("[DEBUG] Documento nuevo: '{}'", doc_id);

                                            if let Ok(ms) = microservicio.lock() {
                                                ms.manejar_nuevo_documento(&nodo_id, doc_id);
                                            } else {
                                                eprintln!("[ERROR] No se pudo lockear el microservicio");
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



    fn manejar_nuevo_documento(&self, direccion: &str, canal: &str) {
        let cliente_arc = Arc::clone(&self.cliente);

        // Paso 1: verificar si ya lo tenemos, crear documento y suscribirse
        let suscripcion_exitosa = {
            let mut cliente = match cliente_arc.lock() {
                Ok(c) => c,
                Err(_) => {
                    eprintln!("[ERROR] No se pudo lockear el cliente");
                    return;
                }
            };

            if cliente.documentos.contains_key(canal) {
                println!("[DEBUG] Documento '{}' ya existe", canal);
                return;
            }

            cliente.suscribirse_a_documento(canal);

            // Creamos el canal para escuchar PubSub
            let (tx, _rx) = std::sync::mpsc::channel();

            // Suscribirse al canal de documento
            ClienteRedis::suscribirse_a_canal(direccion, canal, tx)
        };

        if !suscripcion_exitosa {
            eprintln!(
                "[ERROR] No se pudo suscribir al canal del documento '{}'",
                canal
            );
            return;
        }

        // Paso 2: lanzar loop de persistencia por documento
        let micro = Arc::new(Mutex::new(Self {
            cliente: Arc::clone(&self.cliente),
        }));

        Self::lanzar_loop_documento(micro, direccion.to_string(), canal.to_string());
    }

    fn lanzar_loop_documento(
        microservicio: Arc<Mutex<Microservicio>>,
        nodo_id: String,
        canal: String,
    ) {
        let nodo_id_clon = nodo_id.clone();
        let canal_clon = canal.clone();

        thread::spawn(move || {
            let mut buffer = Vec::new();
            let mut tmp = [0u8; 512];

            // Paso 1: obtener cliente_arc
            let cliente_arc = match microservicio.lock().map(|ms| Arc::clone(&ms.cliente)) {
                Ok(arc) => arc,
                Err(e) => {
                    eprintln!("[ERROR] No se pudo obtener cliente del microservicio: {}", e);
                    return;
                }
            };

            // Paso 2: obtener el stream del nodo
            let mut stream = match cliente_arc.lock()
                .map(|cliente| Self::obtener_stream(&*cliente, &nodo_id_clon))
            {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    eprintln!("[ERROR] No se pudo obtener stream para nodo '{}': {}", nodo_id_clon, e);
                    return;
                }
                Err(e) => {
                    eprintln!("[ERROR] No se pudo lockear el cliente: {}", e);
                    return;
                }
            };

            // Paso 3: loop de lectura de mensajes del canal
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) => break, // conexión cerrada
                    Ok(n) => {
                        buffer.extend_from_slice(&tmp[..n]);

                        while let Ok(Some(elem)) = parse_element(&mut buffer) {
                            if let Element::List(parts) = elem {
                                if parts.len() == 3 {
                                    if let Element::RedisString(payload) = &parts[2] {
                                        if let Ok(mut ms) = microservicio.lock() {
                                            ms.interpretar_mensaje(&canal_clon, payload);
                                        } else {
                                            eprintln!("[ERROR] No se pudo lockear microservicio");
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "[ERROR] Fallo leyendo stream del canal '{}': {}",
                            canal_clon, e
                        );
                        break;
                    }
                }

                thread::sleep(Duration::from_millis(50));
            }
        });
    }


fn lanzar_loop_persistencia(micro: Arc<Mutex<Microservicio>>) {
    thread::spawn(move || {
        loop {
            let cliente_arc = match micro.lock().map(|ms| Arc::clone(&ms.cliente)) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("[ERROR] No se pudo obtener cliente del microservicio: {}", e);
                    thread::sleep(std::time::Duration::from_secs(30));
                    continue;
                }
            };

            // Clonar documentos y nodo_actual dentro del lock
            let (documentos, nodo_actual_opt) = match cliente_arc.lock() {
                Ok(cliente) => (cliente.documentos.clone(), cliente.nodo_actual.clone()),
                Err(e) => {
                    eprintln!("[ERROR] No se pudo lockear cliente para persistencia: {}", e);
                    thread::sleep(std::time::Duration::from_secs(30));
                    continue;
                }
            };

            // Verificar que haya nodo_actual
            let Some(nodo_actual_arc) = nodo_actual_opt else {
                eprintln!("[WARN] No hay nodo_actual configurado en el cliente");
                thread::sleep(std::time::Duration::from_secs(30));
                continue;
            };

            for (canal, doc) in documentos {
                if let Element::RedisString(texto) = doc.contenido {
                    let comando = Element::List(vec![
                        Element::RedisString("SET".into()),
                        Element::RedisString(canal.clone()),
                        Element::RedisString(texto.clone()),
                    ]);

                    let envio_resultado = cliente_arc
                        .lock()
                        .ok()
                        .and_then(|mut c| c.enviar_elemento(&comando));

                    match envio_resultado {
                        Some(resp) => println!("[DEBUG] Persistido '{}': {:?}", canal, resp),
                        None => eprintln!("[ERROR] No se pudo persistir '{}'", canal),
                    }
                }
            }

            thread::sleep(std::time::Duration::from_secs(30));
        }
    });
}

    fn obtener_stream(cliente: &ClienteRedis, nodo_id: &str) -> Result<TcpStream> {
        let nodo_arc = cliente
            .nodos
            .get(nodo_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Nodo no encontrado"))?;

        let nodo = nodo_arc
            .lock()
            .map_err(|_| io::Error::new(io::ErrorKind::Other, "Fallo el lock del nodo"))?;

        let stream_ref = nodo
            .stream_pubsub
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "Stream no conectado"))?;

        stream_ref.try_clone()
    }
}

impl Interpretable for Microservicio {
    fn interpretar_mensaje(&mut self, canal: &str, mensaje: &str) {
        let id_local = match self.cliente.lock() {
            Ok(cliente) => cliente.id.clone(),
            Err(_) => {
                eprintln!("[ERROR] No se pudo obtener el ID del cliente");
                return;
            }
        };

        let Some(msg) = MensajeRecibido::parsear(mensaje, &id_local) else {
            return;
        };

        match msg {
            MensajeRecibido::Join { usuario } => {
                let mut cliente = match self.cliente.lock() {
                    Ok(c) => c,
                    Err(_) => {
                        eprintln!("[ERROR] No se pudo bloquear el cliente");
                        return;
                    }
                };

                if cliente.documentos.contains_key(canal) {
                    cliente.agregar_usuario(canal.to_string(), &usuario);
                    return;
                }

                // Obtener nodo correspondiente (por nombre de canal/documento)
                let nodo_opt = cliente.nodos.get(canal).cloned();
                let mut stream = if let Some(nodo_arc) = nodo_opt {
                    if let Ok(mut nodo) = nodo_arc.lock() {
                        nodo.stream_comandos
                            .as_mut()
                            .map(|s| s.try_clone().ok())
                            .flatten()
                    } else {
                        None
                    }
                } else {
                    None
                };

                // Intentar recuperar contenido si hay stream
                if let Some(mut s) = stream.take() {
                    let cmd = format!("GET {}\r\n", canal);
                    if s.write_all(cmd.as_bytes()).is_ok() {
                        let mut buffer = [0u8; 1024];
                        if let Ok(n) = s.read(&mut buffer) {
                            let mut datos = buffer[..n].to_vec();
                            if let Ok(Some(Element::RedisString(contenido))) = parse_element(&mut datos) {
                                cliente.suscribirse_a_documento(&canal);
                                cliente.actualizar_contenido_parcial(canal.to_string(), 0, usize::MAX, &contenido);
                            }
                        }
                    }
                }

                cliente.agregar_usuario(canal.to_string(), &usuario);
                drop(cliente);
                self.responder_estado(canal);
            }

            MensajeRecibido::Edit { inicio, fin, contenido } => {
                if let Ok(mut cliente) = self.cliente.lock() {
                    cliente.actualizar_contenido_parcial(
                        canal.to_string(),
                        inicio,
                        fin,
                        &contenido,
                    );
                }
            }
            MensajeRecibido::Leave { usuario } => {
                let mut cliente = match self.cliente.lock() {
                    Ok(c) => c,
                    Err(_) => {
                        eprintln!("[ERROR] No se pudo bloquear el cliente");
                        return;
                    }
                };

                if let Some(doc) = cliente.documentos.get_mut(canal) {
                    doc.usuarios.remove(&usuario);
                    println!("[DEBUG] '{}' se fue del documento '{}'", usuario, canal);

                    // Si no quedan usuarios, cerrar el documento
                    if doc.usuarios.is_empty() {
                        drop(doc);
                        cliente.cerrar_documento(canal);
                        println!("[DEBUG] Cerrando documento '{}'", canal);
                    }
                }
            }


            MensajeRecibido::State { .. } => {
                // ignorar, nunca llega al microservicio
            }
        }
    }
}
