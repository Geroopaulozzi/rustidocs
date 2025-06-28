use common::cliente_redis::ClienteRedis;
use common::element::Element;
use common::interprete::Interpretable;
use common::mensaje::MensajeRecibido;
use common::nodo_utils::cargar_nodos_master;
use common::parser::parse_element;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use std::sync::mpsc::Receiver;

/// Microservicio responsable de:
/// - Conectarse a nodos master Redis simulados;
/// - Escuchar el canal `canal_control` para nuevos documentos (`NUEVO|...`);
/// - Responder a eventos de colaboración (`JOIN`, `EDIT`, `LEAVE`);
/// - Publicar el estado actual (`STATE|...`) a nuevos editores;
/// - Persistir periódicamente el contenido en Redis.
///
/// Este microservicio implementa la lógica de colaboración para documentos compartidos.
#[derive(Clone)]
pub struct Microservicio {
    /// Cliente Redis con capacidades extendidas (Pub/Sub, manejo de documentos, etc.)
    pub cliente: Arc<Mutex<ClienteRedis>>,
}

impl Microservicio {
    pub fn nuevo() -> Self {
        let mut cliente = ClienteRedis::nuevo();
        cliente.user = Some("camel_case".to_string());
        cliente.password = Some("camel_case".to_string());
        Self {
            cliente: Arc::new(Mutex::new(cliente)),
        }
    }
    /// Inicia el microservicio:
    /// - Se conecta a todos los nodos master.
    /// - Se suscribe al canal de control.
    /// - Lanza hilos para manejar nuevos documentos y persistencia.
    pub fn iniciar(&mut self) {
        let masters = cargar_nodos_master();
        if masters.is_empty() {
            eprintln!("[ERROR] No se detectaron nodos master");
            return;
        }

        let micro = Arc::new(Mutex::new(Self {
            cliente: Arc::clone(&self.cliente),
        }));

        for (_id_nodo, direccion) in masters {
            let canal = "canal_control";
            println!("[DEBUG] Conectando al nodo '{}'", direccion);

            let cliente_ok = if let Ok(mut cliente) = self.cliente.lock() {
                if cliente.conectar_a_nodo(&direccion).is_ok() {
                    if cliente.nodo_actual.is_none() {
                        if let Some(nodo) = cliente.nodos.get(&direccion) {
                            cliente.nodo_actual = Some(Arc::clone(nodo));
                        }
                    }
                    true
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

            if let Ok(mut cliente) = self.cliente.lock() {
                if !cliente.suscribirse_a_canal(canal, tx) {
                    eprintln!(
                        "[ERROR] Falló la suscripción a canal_control en {}",
                        direccion
                    );
                    continue;
                }
            } else {
                eprintln!("[ERROR] No se pudo lockear el cliente para suscribirse a canal_control");
                continue;
            }

            // Lanzar loop de control con el rx que escucha canal_control
            Microservicio::lanzar_loop_control(
                Arc::clone(&self.cliente),
                direccion.clone(),
                canal.to_string(),
                Arc::clone(&micro),
                rx,
            );
        }

        // Lanzar loop de persistencia global
        Microservicio::lanzar_loop_persistencia(Arc::clone(&micro));

        // Mantener el microservicio corriendo
        loop {
            thread::sleep(Duration::from_secs(60));
        }
    }

    /// Publica el estado actual del documento (`STATE`) en el canal correspondiente.
    /// Esto ocurre en respuesta a un `JOIN`.
    fn responder_estado(&self, canal: &str) {
        if let Ok(cliente) = self.cliente.lock() {
            if let Some(doc) = cliente.obtener_estado(canal) {
                let contenido = match &doc.contenido {
                    Element::RedisString(t) => t.clone(),
                    Element::List(_) => "<planilla>".to_string(),
                    _ => "<desconocido>".to_string(),
                };

                let usuarios: Vec<String> = doc.usuarios.iter().cloned().collect();
                let usuarios_csv = usuarios.join(",");
                let respuesta = format!("STATE|{}|{}", contenido, usuarios_csv);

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
    /// Lanza un hilo que escucha el canal de control del nodo.
    /// Interpreta mensajes como `NUEVO|doc_id`.
    pub fn lanzar_loop_control(
        _cliente: Arc<Mutex<ClienteRedis>>, // opcional pero lo dejamos por firma
        nodo_id: String,
        _canal: String,
        microservicio: Arc<Mutex<Microservicio>>,
        rx: Receiver<(String, String)>, // el canal que recibe (canal, payload)
    ) {
        thread::spawn(move || {
            while let Ok((_canal_recibido, payload)) = rx.recv() {
                let payload_limpio = payload.trim();

                if let Some(doc_id) = payload_limpio.strip_prefix("NUEVO|") {
                    println!("[DEBUG] ✅ Match con NUEVO para documento '{}'", doc_id);

                    if let Ok(ms) = microservicio.lock() {
                        ms.manejar_nuevo_documento(&nodo_id, doc_id);
                    } else {
                        eprintln!("[ERROR] No se pudo lockear el microservicio para manejar NUEVO");
                    }
                } else {
                    println!(
                        "[DEBUG] Payload no coincide con 'NUEVO|': '{}'",
                        payload_limpio
                    );
                }
            }

            println!("[DEBUG]Finalizado loop_control del nodo '{}'", nodo_id);
        });
    }

    /// Maneja un nuevo documento anunciado en `canal_control`:
    /// - Se suscribe al canal del documento.
    /// - Crea la entrada en el cliente.
    /// - Lanza el hilo de escucha del documento.
    fn manejar_nuevo_documento(&self, direccion: &str, canal: &str) {
        let cliente_arc = Arc::clone(&self.cliente);

        let (tx, rx) = {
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
            std::sync::mpsc::channel()
        };

        if let Ok(mut cliente) = cliente_arc.lock() {
            if !cliente.suscribirse_a_canal(canal, tx) {
                eprintln!("[ERROR] Falló suscripción al canal '{}'", canal);
                return;
            } else {
                println!("[DEBUG] Suscripto correctamente al canal '{}'", canal);
            }
        } else {
            eprintln!("[ERROR] No se pudo lockear el cliente para suscribirse al canal '{}'", canal);
            return;
        }

        let micro = Arc::new(Mutex::new(Self {
            cliente: Arc::clone(&self.cliente),
        }));

        Self::lanzar_loop_documento(micro, canal.to_string(), rx);
    }
    /// Lanza un hilo que escucha un canal específico del documento.
    /// Interpreta mensajes `JOIN`, `EDIT`, `LEAVE`.
    fn lanzar_loop_documento(
        microservicio: Arc<Mutex<Microservicio>>,
        canal: String,
        rx: std::sync::mpsc::Receiver<(String, String)>,
    ) {
        let canal_clon = canal.clone();

        thread::spawn(move || {
            println!(
                "[DEBUG] Lanzado loop de escucha para canal '{}'",
                canal_clon
            );

            while let Ok((canal_rx, mensaje)) = rx.recv() {
                println!(
                    "[DEBUG] Mensaje recibido de canal '{}': {}",
                    canal_rx, mensaje
                );

                if let Ok(mut ms) = microservicio.lock() {
                    println!("[DEBUG] 🔧 Interpretando mensaje en canal '{}'", canal_clon);
                    ms.interpretar_mensaje(&canal_clon, &mensaje);
                } else {
                    eprintln!("[ERROR] No se pudo lockear microservicio para interpretar mensaje");
                }
            }

            println!(
                "[DEBUG] Finalizado loop de escucha para canal '{}'",
                canal_clon
            );
        });
    }
    /// Lanza un hilo que persiste periódicamente todos los documentos activos.
    /// Guarda contenido tipo RedisString en Redis mediante comandos `SET`.
    fn lanzar_loop_persistencia(micro: Arc<Mutex<Microservicio>>) {
        thread::spawn(move || {
            println!("[DEBUG] 🌀 Lanzando loop de persistencia...");

            loop {
                println!("[DEBUG] ⏳ Intentando obtener lock del microservicio...");
                let cliente_arc = match micro.lock().map(|ms| Arc::clone(&ms.cliente)) {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!(
                            "[ERROR] No se pudo obtener cliente del microservicio: {}",
                            e
                        );
                        thread::sleep(std::time::Duration::from_secs(30));
                        continue;
                    }
                };

                let (documentos, nodo_actual_opt) = match cliente_arc.lock() {
                    Ok(cliente) => (cliente.documentos.clone(), cliente.nodo_actual.clone()),
                    Err(e) => {
                        eprintln!(
                            "[ERROR] No se pudo lockear cliente para persistencia: {}",
                            e
                        );
                        thread::sleep(std::time::Duration::from_secs(30));
                        continue;
                    }
                };

                let Some(_nodo_actual_arc) = nodo_actual_opt else {
                    eprintln!("[WARN]  No hay nodo_actual configurado en el cliente");
                    thread::sleep(std::time::Duration::from_secs(30));
                    continue;
                };

                for (canal, doc) in documentos {
                    if let Element::RedisString(texto) = doc.contenido {
                        println!(
                            "[DEBUG] Preparando persistencia para documento '{}': '{}'",
                            canal, texto
                        );

                        let comando = Element::List(vec![
                            Element::RedisString("SET".into()),
                            Element::RedisString(canal.clone()),
                            Element::RedisString(texto.clone()),
                        ]);

                        println!(
                            "[DEBUG] 📨 Enviando comando SET para '{}': {:?}",
                            canal, comando
                        );

                        let envio_resultado = cliente_arc
                            .lock()
                            .ok()
                            .and_then(|mut c| c.enviar_elemento(&comando));

                        match envio_resultado {
                            Some(resp) => println!("[DEBUG] Persistido '{}': {:?}", canal, resp),
                            None => eprintln!("[ERROR] No se pudo persistir '{}'", canal),
                        }
                    } else {
                        println!(
                            "[DEBUG] Documento '{}' no es RedisString, se omite persistencia",
                            canal
                        );
                    }
                }

                println!("[DEBUG] 💤 Durmiendo 30s antes de la próxima persistencia...");
                thread::sleep(std::time::Duration::from_secs(30));
            }
        });
    }
}
/// Interpreta un mensaje recibido de un canal Pub/Sub:
/// - `JOIN`: Agrega usuario, responde con `STATE`, y sincroniza contenido si es necesario.
/// - `EDIT`: Aplica los cambios en el buffer local.
/// - `LEAVE`: Elimina el usuario del documento; si está vacío, lo cierra.
/// - `STATE`: Ignorado por el microservicio.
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
                println!(
                    "[DEBUG] Recibido JOIN de '{}' en canal '{}'",
                    usuario, canal
                );

                // Paso 1: obtener lock del cliente
                let mut cliente = match self.cliente.lock() {
                    Ok(c) => c,
                    Err(_) => {
                        eprintln!("[ERROR] No se pudo bloquear el cliente");
                        return;
                    }
                };

                // Paso 2: si no tenemos el documento, suscribirnos y obtenerlo
                if !cliente.documentos.contains_key(canal) {
                    // Buscar nodo actual
                    let Some(nodo_arc) = cliente.nodo_actual.clone() else {
                        eprintln!("[ERROR] No hay nodo_actual configurado");
                        return;
                    };

                    // Suscribirse al canal
                    let (tx, _) = std::sync::mpsc::channel();
                    let direccion = nodo_arc
                        .lock()
                        .ok()
                        .map(|n| n.direccion.clone())
                        .unwrap_or_default();
                    if let Ok(mut cliente) = self.cliente.lock() {
                        if !cliente.suscribirse_a_canal(canal, tx) {
                            eprintln!("[ERROR] No se pudo suscribir al canal '{}'", canal);
                            return;
                        }
                    } else {
                        eprintln!("[ERROR] No se pudo lockear el cliente para suscribirse al canal '{}'", canal);
                        return;
                    }

                    // Obtener el contenido persistido
                    let stream = if let Ok(nodo) = nodo_arc.lock() {
                        nodo.stream_comandos
                            .as_ref()
                            .and_then(|s| s.try_clone().ok())
                    } else {
                        None
                    };

                    if let Some(mut s) = stream {
                        let cmd = format!("GET {}\r\n", canal);
                        if s.write_all(cmd.as_bytes()).is_ok() {
                            let mut buffer = [0u8; 1024];
                            if let Ok(n) = s.read(&mut buffer) {
                                let mut datos = buffer[..n].to_vec();
                                if let Ok(Some(Element::RedisString(contenido))) =
                                    parse_element(&mut datos)
                                {
                                    cliente.suscribirse_a_documento(canal);
                                    println!(
                                        "[DEBUG] Documentos actuales: {:?}",
                                        cliente.documentos.keys()
                                    );
                                    cliente.actualizar_contenido_parcial(
                                        canal,
                                        0,
                                        usize::MAX,
                                        &contenido,
                                    );
                                }
                            }
                        }
                    }
                }

                // Paso 3: agregar usuario y responder estado
                cliente.agregar_usuario(canal.to_string(), &usuario);
                drop(cliente);
                self.responder_estado(canal);
            }

            MensajeRecibido::Edit {
                inicio,
                fin,
                contenido,
            } => {
                if let Ok(mut cliente) = self.cliente.lock() {
                    cliente.actualizar_contenido_parcial(canal, inicio, fin, &contenido);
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
                        let _ = doc;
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
