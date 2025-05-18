//! Test de integración para el `ServerLogger`.
//!
//! Verifica que las operaciones enviadas al logger se escriban correctamente al archivo
//! de log una vez alcanzado el umbral de `log_amount_to_flush`.

use servidor::{server_logger::{Operation, ServerLogger}};
use common::element::Element;
use std::fs::{self, File};
use std::io::Read;
use std::thread;

/// Prueba que el `ServerLogger` registre correctamente operaciones en disco.
///
/// Este test:
/// - Inicializa un logger con umbral 3.
/// - Envía 3 operaciones (`Insertion`, `Deletion`, `Get`).
/// - Envia un `Kill` para terminar el hilo.
/// - Verifica que el archivo de log contenga los mensajes en orden inverso (por `pop()`).
#[test]
fn test_server_logger() {
    let log_path = "logs.txt";

    // Elimina el archivo de log si ya existe
    let _ = fs::remove_file(log_path);

    // Crea logger con flush luego de 3 operaciones
    let mut server_logger = ServerLogger::new(log_path.to_string(), 3);
    let sender = server_logger.get_sender();

    // Operaciones a loguear
    let element1 = Element::RedisString("element1".to_string());
    let element2 = Element::Integer(32);
    let element3 = Element::List(vec![element1.clone(), element2.clone()]);

    let operation1 = Operation::Insertion(element1.clone());
    let operation2 = Operation::Deletion(element2.clone());
    let operation3 = Operation::Get(element3.clone());

    // Inicia el logger en un hilo separado
    let child = thread::spawn(move || {
        server_logger.listen();
    });

    // Envía operaciones (activará flush luego de 3)
    sender.send(operation1).unwrap();
    sender.send(operation2).unwrap();
    sender.send(operation3).unwrap();
    sender.send(Operation::Kill).unwrap(); // finaliza el hilo

    child.join().unwrap();

    // Lee y verifica el contenido del log
    let mut log_file = File::open(log_path).unwrap();
    let mut saved_log = String::new();
    log_file.read_to_string(&mut saved_log).unwrap();

    assert_eq!(
        saved_log,
        "Get([element1, 32])\nDeletion(32)\nInsertion(element1)\n".to_string()
    );
}
