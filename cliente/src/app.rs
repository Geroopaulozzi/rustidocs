use eframe::{egui, App, Frame};
use std::{
    collections::HashMap,
    net::TcpStream,
    sync::{Arc, Mutex},
};

use crate::{network, ui};

pub struct RedisApp {
    pub address: String,
    pub port: String,
    pub input: String,
    pub global_log: Arc<Mutex<String>>,
    pub connected: bool,
    pub stream: Option<Arc<Mutex<TcpStream>>>,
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
    fn update(&mut self, ctx: &egui::Context, frame: &mut Frame) {
        // Si acaba de conectar, arrancar hilo lector
        if !self.connected && self.stream.is_some() {
            let stream = self.stream.as_ref().unwrap().clone();
            network::start_reader_thread(
                stream,
                self.global_log.clone(),
                self.channels.clone(),
            );
            self.connected = true;
        }

        ui::render_ui(self, ctx, frame);
    }
}