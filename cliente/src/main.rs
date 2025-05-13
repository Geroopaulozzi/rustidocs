use eframe::{egui, run_native, App, Frame, NativeOptions};
use std::{
    collections::HashMap,
    io::{BufReader, Read, Write},
    net::TcpStream,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use common::element::Element;
use common::serializer::serialize_element;
use servidor::parser::parse_element;

pub struct RedisApp {
    address: String,
    port: String,
    input: String,
    global_log: Arc<Mutex<String>>,
    connected: bool,
    stream: Option<Arc<Mutex<TcpStream>>>,
    channels: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl Default for RedisApp {
    fn default() -> Self {
        Self {
            address: "127.0.0.1".to_string(),
            port: "6381".to_string(),
            input: String::new(),
            global_log: Arc::new(Mutex::new(String::new())),
            connected: false,
            stream: None,
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl App for RedisApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut Frame) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Cliente Redis");

            if !self.connected {
                ui.horizontal(|ui| {
                    ui.label("Host:");
                    ui.text_edit_singleline(&mut self.address);
                    ui.label("Puerto:");
                    ui.text_edit_singleline(&mut self.port);
                    if ui.button("Conectar").clicked() {
                        let endpoint = format!("{}:{}", self.address, self.port);
                        match TcpStream::connect(&endpoint) {
                            Ok(stream) => {
                                stream.set_nonblocking(true).unwrap();
                                let arc_stream = Arc::new(Mutex::new(stream));
                                self.stream = Some(arc_stream.clone());
                                self.connected = true;
                                self
                                    .global_log
                                    .lock()
                                    .unwrap()
                                    .push_str(&format!("[INFO] Conectado a {}\n", endpoint));

                                // Hilo lector
                                let log_clone = self.global_log.clone();
                                let chans_clone = self.channels.clone();
                                thread::spawn(move || {
                                    let mut reader = BufReader::new(
                                        arc_stream.lock().unwrap().try_clone().unwrap(),
                                    );
                                    let mut buf = Vec::new();
                                    let mut tmp = [0u8; 512];
                                    loop {
                                        if let Ok(n) = reader.read(&mut tmp) {
                                            if n > 0 {
                                                buf.extend_from_slice(&tmp[..n]);
                                                while let Ok(Some(elem)) = parse_element(&mut buf) {
                                                    match &elem {
                                                        Element::List(items) => {
                                                            if let Some(Element::RedisString(cmd)) =
                                                                items.get(0)
                                                            {
                                                                match cmd.to_lowercase().as_str() {
                                                                    "subscribe" => {
                                                                        let chan =
                                                                            extract_str(items, 1)
                                                                                .to_string();
                                                                        chans_clone
                                                                            .lock()
                                                                            .unwrap()
                                                                            .entry(chan.clone())
                                                                            .or_insert_with(Vec::new);
                                                                        log_clone
                                                                            .lock()
                                                                            .unwrap()
                                                                            .push_str(&format!(
                                                                                "[SUBSCRIBED] {}\n",
                                                                                chan
                                                                            ));
                                                                    }
                                                                    "unsubscribe" => {
                                                                        let chan =
                                                                            extract_str(items, 1)
                                                                                .to_string();
                                                                        chans_clone
                                                                            .lock()
                                                                            .unwrap()
                                                                            .remove(&chan);
                                                                        log_clone
                                                                            .lock()
                                                                            .unwrap()
                                                                            .push_str(&format!(
                                                                                "[UNSUBSCRIBED] {}\n",
                                                                                chan
                                                                            ));
                                                                    }
                                                                    "message" => {
                                                                        let chan =
                                                                            extract_str(items, 1)
                                                                                .to_string();
                                                                        let msg =
                                                                            extract_str(items, 2)
                                                                                .to_string();
                                                                        if let Some(vec) =
                                                                            chans_clone
                                                                                .lock()
                                                                                .unwrap()
                                                                                .get_mut(&chan)
                                                                        {
                                                                            vec.push(msg.clone());
                                                                        }
                                                                        log_clone
                                                                            .lock()
                                                                            .unwrap()
                                                                            .push_str(&format!(
                                                                                "[PUB] {} ← {}\n",
                                                                                chan, msg
                                                                            ));
                                                                    }
                                                                    other => {
                                                                        log_clone
                                                                            .lock()
                                                                            .unwrap()
                                                                            .push_str(&format!(
                                                                                "[CMD {}] {:?}\n",
                                                                                other, items
                                                                            ));
                                                                    }
                                                                }
                                                            }
                                                        }
                                                        Element::Integer(i) => {
                                                            log_clone
                                                                .lock()
                                                                .unwrap()
                                                                .push_str(&format!("[INT] {}\n", i));
                                                        }
                                                        other => {
                                                            log_clone
                                                                .lock()
                                                                .unwrap()
                                                                .push_str(&format!(
                                                                    "[RESP] {:?}\n",
                                                                    other
                                                                ));
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        thread::sleep(Duration::from_millis(50));
                                    }
                                });
                            }
                            Err(e) => {
                                self.global_log
                                    .lock()
                                    .unwrap()
                                    .push_str(&format!("[ERROR] {}\n", e));
                            }
                        }
                    }
                });
            } else {
                ui.label(format!("Conectado a {}:{}", self.address, self.port));
            }

            ui.separator();

            // Entrada de comandos
            ui.horizontal(|ui| {
                ui.label("Comando:");
                ui.text_edit_singleline(&mut self.input);
                if ui.button("Enviar").clicked() && self.connected {
                    if let Some(stream_arc) = &self.stream {
                        let elem = parse_input_to_element(&self.input);
                        let msg = serialize_element(&elem);
                        if let Err(e) = stream_arc.lock().unwrap().write_all(msg.as_bytes()) {
                            self.global_log
                                .lock()
                                .unwrap()
                                .push_str(&format!("[ERROR] {}\n", e));
                        }
                        self.input.clear();
                    }
                }
            });

            ui.separator();

            egui::CollapsingHeader::new("Log global")
                .default_open(false)
                .show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .max_height(150.0)
                        .show(ui, |ui| {
                            let log = self.global_log.lock().unwrap();
                            ui.label(log.as_str());
                        });
                });

            ui.separator();

            // Cajitas de canales
            let chans = self.channels.lock().unwrap();
            for (chan, msgs) in chans.iter() {
                egui::CollapsingHeader::new(format!("Canal: {}", chan))
                    .default_open(true)
                    .show(ui, |ui| {
                        egui::ScrollArea::vertical()
                            .max_height(200.0)
                            .show(ui, |ui| {
                                for m in msgs {
                                    ui.label(m);
                                }
                            });
                    });
            }
        });
    }
}

fn parse_input_to_element(input: &str) -> Element {
    if input.to_uppercase().starts_with("PUBLISH ") {
        let mut parts = input.splitn(3, ' ');
        let cmd = parts.next().unwrap().to_string();
        let chan = parts.next().unwrap_or("").to_string();
        let msg = parts.next().unwrap_or("").to_string();
        Element::List(vec![
            Element::RedisString(cmd),
            Element::RedisString(chan),
            Element::RedisString(msg),
        ])
    } else {
        let args = input
            .split_whitespace()
            .map(|p| {
                if let Ok(n) = p.parse::<i64>() {
                    Element::Integer(n as i32)
                } else {
                    Element::RedisString(p.to_string())
                }
            })
            .collect();
        Element::List(args)
    }
}

fn extract_str(items: &[Element], pos: usize) -> &str {
    if let Some(Element::RedisString(s)) = items.get(pos) {
        s
    } else {
        ""
    }
}

fn main() -> eframe::Result<()> {
    let options = NativeOptions::default();
    run_native("Cliente", options, Box::new(|_cc| Box::new(RedisApp::default())))?;
    Ok(())
}
