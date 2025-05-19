//! Tests para el componente `ServerLogger`.
//!
//! Verifican la escritura correcta de logs en disco bajo eventos de información
//! y de error, así como el funcionamiento básico del canal y la finalización con `Kill`.

use servidor::server_logger::{ServerLogger, Event};
use servidor::server_logger::Event::{Information, Kill};
use std::fs::{self, File};
use std::io::Read;
use std::path::Path;
use std::thread;

/// Verifica que un evento `Information` se escriba correctamente en el archivo de log.
#[test]
fn test_server_logger_information() {
    let path = Path::new("/tmp/test_server_logger1.log");
    if path.exists() {
        fs::remove_file(path).unwrap();
    }

    let mut logger = ServerLogger::new(path.to_string_lossy().to_string(), 1);
    let sender = logger.get_sender();

    let child = thread::spawn(move || {
        logger.listen();
    });

    sender.send(Information("Information Log".into())).unwrap();
    sender.send(Kill).unwrap();
    child.join().unwrap();

    let mut file = File::open(path).unwrap();
    let mut contents = String::new();
    file.read_to_string(&mut contents).unwrap();

    assert_eq!(contents, "[INFO] Information Log\n");
}

/// Verifica que un evento `ErrorEvent` se escriba correctamente en el archivo de log.
#[test]
fn test_server_logger_error() {
    let path = Path::new("/tmp/test_server_logger2.log");
    if path.exists() {
        fs::remove_file(path).unwrap();
    }

    let mut logger = ServerLogger::new(path.to_string_lossy().to_string(), 1);
    let sender = logger.get_sender();

    let child = thread::spawn(move || {
        logger.listen();
    });

    sender.send(Event::ErrorEvent("Error Log".into())).unwrap();
    sender.send(Kill).unwrap();
    child.join().unwrap();

    let mut file = File::open(path).unwrap();
    let mut contents = String::new();
    file.read_to_string(&mut contents).unwrap();

    assert_eq!(contents, "[ERROR] Error Log\n");
}
