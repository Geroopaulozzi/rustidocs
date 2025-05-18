//! Módulo principal de estado de la aplicación cliente Redis.
//!
//! Contiene la estructura `RedisApp` que mantiene el estado de conexión,
//! logs, input del usuario y suscripciones a canales. Implementa `eframe::App`
//! para renderizar la interfaz gráfica con `egui`.

use eframe::{App, Frame, egui};
use std::{
    collections::HashMap,
    net::TcpStream,
    sync::{Arc, Mutex},
};

use crate::{network, ui};

/// Estructura que representa el estado de la aplicación cliente Redis.
pub struct RedisApp {
    /// Dirección IP del servidor Redis.
    pub address: String,
    /// Puerto del servidor Redis.
    pub port: String,
    /// Comando actual ingresado por el usuario.
    pub input: String,
    /// Log global compartido entre hilos.
    pub global_log: Arc<Mutex<String>>,
    /// Indica si el cliente está conectado al servidor.
    pub connected: bool,
    /// Stream TCP hacia el servidor Redis.
    pub stream: Option<Arc<Mutex<TcpStream>>>,
    /// Suscripciones activas: canal → mensajes.
    pub channels: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl Default for RedisApp {
    fn default() -> Self {
        Self {
            address: "127.0.0.1".into(),
            port: "6381".into(),
            input: String::new(),
            global_log: Arc::new(Mutex::new(String::new())),
            connected: false,
            stream: None,
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl App for RedisApp {
    /// Método principal que actualiza la aplicación por frame.
    ///
    /// Si hay un `stream` pero aún no se ha iniciado la lectura, lanza un hilo
    /// que escucha mensajes del servidor y actualiza el log o los canales.
    fn update(&mut self, ctx: &egui::Context, frame: &mut Frame) {
        if !self.connected && self.stream.is_some() {
            let stream = self.stream.as_ref().unwrap().clone();
            network::start_reader_thread(stream, self.global_log.clone(), self.channels.clone());
            self.connected = true;
        }

        ui::render_ui(self, ctx, frame);
    }
}
