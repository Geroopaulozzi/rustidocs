use common::cliente_redis::{ClienteRedis, ContenidoDocumento};
use std::{thread, time::Duration};

/// Guarda periódicamente los documentos almacenados en el cliente Redis.
///
/// Cada 30 segundos, recorre los documentos activos y los persiste en todos
/// los nodos conectados utilizando el comando `SET`.
///
/// # Parámetros
/// - `cliente`: Instancia del cliente Redis que contiene documentos y nodos conectados.
///
/// # Detalles de funcionamiento
/// - Solo guarda documentos de tipo `Texto` (`ContenidoDocumento::Texto`).
/// - Intenta enviar el contenido por todos los streams activos a los nodos.
/// - En caso de error de escritura, se informa por consola.
///
/// Este método debe ejecutarse en un hilo separado si se desea mantener la aplicación interactiva.
pub fn guardar_documentos_periodicamente(mut cliente: ClienteRedis) {
    loop {
        // Recorre todos los documentos abiertos
        for (canal, doc) in &cliente.documentos {
            // Solo persiste si el contenido es texto plano
            if let ContenidoDocumento::Texto(texto) = &doc.contenido {
                let comando = format!("SET {} {}\r\n", canal, texto);

                // Intenta guardar el contenido en todos los nodos conectados
                for (_nodo_id, nodo) in &mut cliente.nodos {
                    if let Some(stream) = nodo.stream.as_mut() {
                        if let Err(e) = stream.write_all(comando.as_bytes()) {
                            eprintln!("[ERROR] Al guardar {}: {}", canal, e);
                        } else {
                            println!(
                                "[INFO] Documento '{}' guardado en nodo '{}'",
                                canal, nodo.id
                            );
                        }
                    }
                }
            }
        }

        // Espera 30 segundos antes de la siguiente ronda de persistencia
        thread::sleep(Duration::from_secs(30));
    }
}
