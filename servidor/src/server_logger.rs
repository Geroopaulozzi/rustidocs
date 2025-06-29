//! Logger asincrónico para eventos del servidor.
//!
//! Este componente se encarga de registrar eventos (informativos, importantes o de error)
//! en un archivo de log de manera desacoplada del hilo principal. Utiliza un canal para
//! recibir eventos y los escribe en disco cuando se acumulan una cierta cantidad o cuando
//! se recibe una señal de finalización.

use chrono::Local;
use common::errors;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::mpsc::{Receiver, Sender, channel};

/// Tipos de eventos que se pueden loguear.
pub enum Event {
    /// Mensaje informativo.
    Information(String),
    /// Mensaje de error.
    ErrorEvent(String),
    /// Mensaje importante que siempre se imprime en consola.
    Important(String),
    /// Señal de terminación del logger.
    Kill,
}

/// Logger de eventos del servidor que escucha por canal y escribe en archivo.
///
/// Se ejecuta en un hilo separado, recibiendo eventos por un canal `mpsc::Receiver<Event>`.
/// Al alcanzar el límite de eventos en buffer, los escribe en el archivo especificado.
pub struct ServerLogger {
    buffer: Vec<Event>,
    receiver: Receiver<Event>,
    sender: Sender<Event>,
    log_file: String,
    info_mode: bool,
}

impl ServerLogger {
    /// Crea una nueva instancia del logger.
    ///
    /// # Argumentos
    /// - `log_file`: Ruta al archivo donde se escriben los logs.
    /// - `info_mode`: Si está activado, se imprimen también los eventos informativos por consola.
    pub fn new(log_file: String, info_mode: bool) -> ServerLogger {
        let (sender, receiver): (Sender<Event>, Receiver<Event>) = channel();
        ServerLogger {
            buffer: Vec::new(),
            receiver,
            sender,
            log_file,
            info_mode,
        }
    }

    /// Devuelve un clon del `Sender` para enviar eventos desde otros hilos.
    pub fn get_sender(&self) -> Sender<Event> {
        self.sender.clone()
    }

    /// Escribe todos los eventos acumulados en el buffer al archivo de log.
    ///
    /// Devuelve un `Result` que indica si la operación fue exitosa o no.
    fn flush_log(&mut self) -> Result<(), errors::Error> {
        let now = Local::now();
        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_file)
        {
            Ok(f) => f,
            Err(_) => return Err(errors::Error::CouldntOpenFile),
        };

        while let Some(event) = self.buffer.pop() {
            let line = match event {
                Event::Information(msg) => {
                    if self.info_mode {
                        println!("[{}] [INFO] {}", now.format("%Y-%m-%d %H:%M:%S"), msg);
                    }
                    format!("[{}] [INFO] {}\n", now.format("%Y-%m-%d %H:%M:%S"), msg)
                }
                Event::ErrorEvent(msg) => {
                    println!("[{}] [ERROR] {}", now.format("%Y-%m-%d %H:%M:%S"), msg);
                    format!("[{}] [ERROR] {}\n", now.format("%Y-%m-%d %H:%M:%S"), msg)
                }
                Event::Important(msg) => {
                    println!("[{}] [IMPORTANT] {}", now.format("%Y-%m-%d %H:%M:%S"), msg);
                    format!(
                        "[{}] [IMPORTANT] {}\n",
                        now.format("%Y-%m-%d %H:%M:%S"),
                        msg
                    )
                }
                Event::Kill => continue,
            };
            if file.write_all(line.as_bytes()).is_err() {
                return Err(errors::Error::CouldntWriteFile);
            }
        }

        Ok(())
    }

    /// Bucle de escucha que procesa los eventos recibidos por canal.
    ///
    /// Este método bloquea hasta recibir una señal de `Kill` o que el `Sender` muera.
    pub fn listen(&mut self) {
        loop {
            let event = match self.receiver.recv() {
                Ok(event) => event,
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

            match event {
                Event::Kill => break,
                _ => {
                    self.buffer.push(event);

                    if let Err(e) = self.flush_log() {
                        println!("{}", e);
                    }
                }
            }
        }
    }
}
