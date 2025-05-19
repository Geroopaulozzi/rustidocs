//! Módulo de logging.
//!
//! Implementa un logger simple que escribe mensajes en un archivo
//! especificado por el usuario. El logger es seguro para concurrencia
//! usando un `Mutex` y no mantiene un file handle global abierto.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Mutex;

/// Logger que escribe mensajes a un archivo de log.
///
/// Cada vez que se registra un mensaje, se abre el archivo, se escribe
/// la línea y se cierra automáticamente. Esto evita mantener un `File`
/// abierto en memoria durante toda la ejecución, cumpliendo con la
/// restricción del proyecto.
pub struct FileLogger {
    /// Ruta al archivo de log.
    log_file: String,
    /// Mutex para asegurar que sólo un hilo escriba a la vez.
    lock: Mutex<()>,
}

impl FileLogger {
    /// Crea un nuevo logger a partir de la ruta del archivo.
    ///
    /// # Argumentos
    /// - `log_file`: Ruta del archivo donde se escribirá el log.
    pub fn new(log_file: String) -> Self {
        FileLogger {
            log_file,
            lock: Mutex::new(()),
        }
    }

    /// Registra un mensaje de nivel INFO.
    ///
    /// Agrega el prefijo `[INFO]` y lo escribe al archivo.
    ///
    /// # Ejemplo
    /// 
    /// logger.info("Servidor iniciado en el puerto 6379");
    /// 
    pub fn info(&self, msg: &str) {
        self.write("INFO", msg);
    }

    /// Registra un mensaje de nivel ERROR.
    ///
    /// Agrega el prefijo `[ERROR]` y lo escribe al archivo.
    ///
    /// # Ejemplo
    /// 
    /// logger.error("No se pudo bindear el puerto");
    /// 
    pub fn error(&self, msg: &str) {
        self.write("ERROR", msg);
    }

    /// Función interna que escribe un mensaje formateado con nivel dado.
    ///
    /// Se asegura exclusividad mediante el `Mutex`, abre el archivo
    /// en modo append, escribe el mensaje y lo cierra.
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
