use common::cliente_redis::{ClienteRedis, ContenidoDocumento};
use std::{thread, time::Duration};

pub fn guardar_documentos_periodicamente(mut cliente: ClienteRedis) {
    loop {
        for (canal, doc) in &cliente.documentos {
            if let ContenidoDocumento::Texto(texto) = &doc.contenido {
                let comando = format!("SET {} {}\r\n", canal, texto);

                for (_nodo_id, nodo) in &mut cliente.nodos {
                    if let Some(stream) = nodo.stream.as_mut() {
                        if let Err(e) = stream.write_all(comando.as_bytes()) {
                            eprintln!("[ERROR] Al guardar {}: {}", canal, e);
                        } else {
                            println!("[INFO] Documento '{}' guardado en nodo '{}'", canal, nodo.id);
                        }
                    }
                }
            }
        }

        thread::sleep(Duration::from_secs(30));
    }
}