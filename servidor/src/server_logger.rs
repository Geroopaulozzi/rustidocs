//! Logger estructurado para operaciones de infraestructura del servidor.
//!
//! Este logger permite loguear operaciones de `Element` como inserciones, lecturas y eliminaciones,
//! en un archivo de manera asincrónica usando un canal. Se puede controlar la cantidad de logs
//! que se deben acumular en memoria antes de hacer flush al disco.

use common::{element::Element, errors};
use std::fmt;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::mpsc::{Receiver, Sender, channel};

/// Representa una operación que puede ser logueada.
pub enum Operation {
    /// Inserción de un valor.
    Insertion(Element),
    /// Eliminación de un valor.
    Deletion(Element),
    /// Lectura (get) de un valor.
    Get(Element),
    /// Finaliza el logger.
    Kill,
}

impl fmt::Display for Operation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Operation::Insertion(x) => write!(f, "Insertion({})", x),
            Operation::Deletion(x) => write!(f, "Deletion({})", x),
            Operation::Get(x) => write!(f, "Get({})", x),
            Operation::Kill => write!(f, "Kill Logger"),
        }
    }
}

/// Logger que escucha operaciones enviadas por un canal y las escribe al archivo de log.
///
/// Se puede configurar cuántas operaciones se deben acumular antes de escribirlas a disco (`flush`).
/// Esto permite minimizar la latencia por I/O y mantener el sistema eficiente.
pub struct ServerLogger {
    buffer: Vec<Operation>,
    receiver: Receiver<Operation>,
    sender: Sender<Operation>,
    log_file: String,
    log_amount_to_flush: usize,
}

impl ServerLogger {
    /// Crea una nueva instancia del logger.
    ///
    /// # Argumentos
    /// - `log_file`: Ruta al archivo donde se escriben los logs.
    /// - `log_amount_to_flush`: Cantidad de operaciones antes de hacer `flush` automático.
    pub fn new(log_file: String, log_amount_to_flush: usize) -> ServerLogger {
        let (sender, receiver): (Sender<Operation>, Receiver<Operation>) = channel();
        ServerLogger {
            buffer: Vec::new(),
            receiver,
            sender,
            log_file,
            log_amount_to_flush,
        }
    }

    /// Devuelve un `Sender<Operation>` para enviar operaciones al logger.
    pub fn get_sender(&self) -> Sender<Operation> {
        self.sender.clone()
    }

    /// Escribe todas las operaciones acumuladas en el archivo de log.
    ///
    /// Esta función es llamada automáticamente cuando el buffer alcanza
    /// el tamaño `log_amount_to_flush`, o manualmente si se requiere.
    fn flush_log(&mut self) -> Result<(), errors::Error> {
        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_file.as_str())
        {
            Ok(opened_file) => opened_file,
            Err(_) => return Err(errors::Error::CouldntOpenFile),
        };
        while let Some(operation) = self.buffer.pop() {
            if writeln!(file, "{}", operation).is_err() {
                return Err(errors::Error::CouldntWriteFile);
            }
        }
        Ok(())
    }

    /// Inicia el bucle de escucha que bloquea esperando operaciones por canal.
    ///
    /// Se detiene cuando recibe una operación `Kill`, o si el `Sender` muere.
    /// Cuando el canal muere inesperadamente, se escribe un error en el log.
    pub fn listen(&mut self) {
        loop {
            let operation = match self.receiver.recv() {
                Ok(operation) => operation,
                Err(_) => {
                    let _ = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&self.log_file)
                        .and_then(|mut f| {
                            f.write_all(errors::Error::ReceiverDied.to_string().as_bytes())
                        });
                    break;
                }
            };

            match operation {
                Operation::Kill => break,
                _ => {
                    self.buffer.push(operation);
                    if self.buffer.len() >= self.log_amount_to_flush {
                        if let Err(error) = self.flush_log() {
                            println!("{}", error);
                        }
                    }
                }
            }
        }
    }
}
