//! Módulo de logging

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Mutex;

pub struct FileLogger {
    log_file: String,
    lock: Mutex<()>,
}

impl FileLogger {
    /// Crea un nuevo logger con la ruta de archivo.
    pub fn new(log_file: String) -> Self {
        FileLogger {
            log_file,
            lock: Mutex::new(()),
        }
    }

    /// Registra un evento en nivel INFO.
    pub fn info(&self, msg: &str) {
        self.write("INFO", msg);
    }

    /// Registra un evento en nivel ERROR.
    pub fn error(&self, msg: &str) {
        self.write("ERROR", msg);
    }

    fn write(&self, level: &str, msg: &str) {
        let _guard = self.lock.lock().unwrap();
        let record = format!("[{}] {}\n", level, msg);
        let _ = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_file)
            .and_then(|mut f| f.write_all(record.as_bytes()));
    }
}
