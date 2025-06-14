use common::cliente_redis::{ClienteRedis, ContenidoDocumento};
use common::element::Element;
use common::parser::parse_element;
use common::serializer::serialize_element;
use std::thread;


use std::io::{Read, Write};
use std::time::{Duration, SystemTime};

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
        let canal = "doc:1".to_string();

        self.inicializar_conexion_y_suscripcion(nodo_id, direccion, &canal);
        self.lanzar_loop_de_persistencia();

        self.escuchar_mensajes(nodo_id, canal);
    }
    
    fn inicializar_conexion_y_suscripcion(&mut self, nodo_id: &str, direccion: &str, canal: &str) {
        self.cliente
            .conectar_a_nodo(nodo_id, direccion)
            .expect("No se pudo conectar al nodo");

        self.cliente.suscribirse_a_documento(canal);

        let sub_cmd = Element::List(vec![
            Element::RedisString("SUBSCRIBE".into()),
            Element::RedisString(canal.to_string()),
        ]);

        let serialized = serialize_element(&sub_cmd);

        let stream = self
            .cliente
            .nodos
            .get_mut(nodo_id)
            .expect("Nodo no encontrado")
            .stream
            .as_mut()
            .expect("Conexión no disponible");

        stream
            .write_all(serialized.as_bytes())
            .expect("Error enviando SUBSCRIBE");
    }

    fn escuchar_mensajes(&mut self, nodo_id: &str, canal: String) {
        let mut stream = self
            .cliente
            .nodos
            .get_mut(nodo_id)
            .expect("Nodo no encontrado")
            .stream
            .as_ref()
            .expect("Conexión no disponible")
            .try_clone()
            .expect("No se pudo clonar el stream");

        let mut buffer = Vec::new();
        let mut tmp = [0u8; 512];

        loop {
            match stream.read(&mut tmp) {
                Ok(0) => {
                    println!("Servidor cerró la conexión.");
                    break;
                }
                Ok(n) => {
                    buffer.extend_from_slice(&tmp[..n]);

                    let mensaje_opt = {
                        let mut mensaje = None;

                        while let Ok(Some(elem)) = parse_element(&mut buffer) {
                            if let Element::List(parts) = elem {
                                if parts.len() == 3 {
                                    if let (
                                        Element::RedisString(typ),
                                        Element::RedisString(_chan),
                                        Element::RedisString(payload),
                                    ) = (&parts[0], &parts[1], &parts[2])
                                    {
                                        if typ == "message" {
                                            mensaje = Some(payload.clone());
                                        }
                                    }
                                }
                            }
                        }

                        mensaje
                    };

                    if let Some(mensaje) = mensaje_opt {
                        self.manejar_mensaje(&canal, &mensaje);
                    }
                }
                Err(e) => {
                    eprintln!("Error leyendo del servidor: {e}");
                    break;
                }
            }

            thread::sleep(Duration::from_millis(100));
        }
    }

    fn lanzar_loop_de_persistencia(&self) {
        let cliente_clon = self.cliente.clone();

        thread::spawn(move || loop {
            for (canal, doc) in &cliente_clon.documentos {
                if let ContenidoDocumento::Texto(texto) = &doc.contenido {
                    let comando = format!("SET {} {}\r\n", canal, texto);
                    for (_id, nodo) in &cliente_clon.nodos {
                        if let Some(stream) = nodo.stream.as_ref() {
                            if let Err(e) = stream.write_all(comando.as_bytes()) {
                                eprintln!("[ERROR] Al guardar '{}': {}", canal, e);
                            } else {
                                println!("[INFO] Guardado '{}': '{}'", canal, texto);
                            }
                        }
                    }
                }
            }
            thread::sleep(Duration::from_secs(30));
        });
    }

    pub fn manejar_mensaje(&mut self, canal: &str, mensaje: &str) {
        self.cliente.manejar_mensaje(canal, mensaje);

        if let Some(doc) = self.cliente.documentos.get_mut(canal) {
            doc.ultima_actualizacion = SystemTime::now();
        }

        if mensaje.starts_with("JOIN|") {
            self.responder_estado(canal);
        }
    }

    fn responder_estado(&self, canal: &str) {
        if let Some(doc) = self.cliente.obtener_estado(canal) {
            let contenido = match &doc.contenido {
                ContenidoDocumento::Texto(t) => t.clone(),
                ContenidoDocumento::Planilla(_) => "<planilla>".to_string(),
            };

            let usuarios: Vec<String> = doc.usuarios.iter().cloned().collect();
            let respuesta = format!("STATE|{}|{:?}", contenido, usuarios);

            let _ = self.cliente.publicar(canal, &respuesta);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::cliente_redis::ContenidoDocumento;

    #[test]
    fn test_manejar_mensaje_join_y_edit() {
        let mut micro = Microservicio::nuevo();
        let canal = "doc:test";

        // Simulamos suscripción
        micro.cliente.suscribirse_a_documento(canal);

        // JOIN
        micro.manejar_mensaje(canal, "JOIN|alice");
        let doc = micro.cliente.obtener_estado(canal).unwrap();
        assert!(doc.usuarios.contains("alice"));

        // EDIT
        micro.manejar_mensaje(canal, "EDIT|Hola mundo");
        let doc = micro.cliente.obtener_estado(canal).unwrap();
        match &doc.contenido {
            ContenidoDocumento::Texto(t) => assert_eq!(t, "Hola mundo"),
            _ => panic!("Esperado texto"),
        }

        // Verificamos que tenga timestamp actualizado
        assert!(doc.ultima_actualizacion.elapsed().unwrap().as_secs() < 5);
    }
}