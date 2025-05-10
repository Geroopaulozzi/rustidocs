use eframe::{egui, run_native, App, Frame, NativeOptions};
use std::{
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
    input: String,
    log: Arc<Mutex<String>>,
    connected: bool,
    stream: Option<Arc<Mutex<TcpStream>>>,
}

impl Default for RedisApp {
    fn default() -> Self {
        Self {
            input: String::new(),
            log: Arc::new(Mutex::new(String::new())),
            connected: false,
            stream: None,
        }
    }
}

impl App for RedisApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut Frame) {
        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Consola Redis camel_case");

            // Botón de conexión
            if !self.connected && ui.button("Conectar a 127.0.0.1:6381").clicked() {
                match TcpStream::connect("127.0.0.1:6381") {
                    Ok(mut stream) => {
                        stream.set_nonblocking(true).unwrap();
                        let stream_arc = Arc::new(Mutex::new(stream));
                        self.stream = Some(stream_arc.clone());
                        self.connected = true;
                        self.log.lock().unwrap().push_str("[INFO] Conectado.\n");

                        // Hilo receptor
                        let log = self.log.clone();
                        thread::spawn(move || {
                            let mut reader = BufReader::new(
                                stream_arc.lock().unwrap().try_clone().unwrap()
                            );
                            let mut buf = Vec::new();
                            let mut tmp = [0u8; 512];
                            loop {
                                if let Ok(n) = reader.read(&mut tmp) {
                                    if n > 0 {
                                        buf.extend_from_slice(&tmp[..n]);
                                        while let Ok(Some(elem)) = parse_element(&mut buf) {
                                            let msg = match &elem {
                                                Element::List(items) => {
                                                    if let Some(Element::RedisString(cmd)) = items.get(0) {
                                                        match cmd.to_lowercase().as_str() {
                                                            "subscribe" => {
                                                                format!(
                                                                    "[SUBSCRIBED] '{}'\n",
                                                                    extract_str(items, 1)
                                                                )
                                                            }
                                                            "message" => {
                                                                format!(
                                                                    "[PUB] canal '{}': {}\n",
                                                                    extract_str(items, 1),
                                                                    extract_str(items, 2)
                                                                )
                                                            }
                                                            _ => format!("[LIST] {:?}\n", items),
                                                        }
                                                    } else {
                                                        format!("[LIST] {:?}\n", items)
                                                    }
                                                }
                                                Element::Integer(i) => format!("[INT] {}\n", i),
                                                _ => format!("[RESP] {:?}\n", elem),
                                            };
                                            log.lock().unwrap().push_str(&msg);
                                        }
                                    }
                                }
                                thread::sleep(Duration::from_millis(50));
                            }
                        });
                    }
                    Err(e) => {
                        self.log.lock().unwrap().push_str(&format!("[ERROR] {}\n", e));
                    }
                }
            }

            ui.separator();

            // Entrada de comandos
            ui.horizontal(|ui| {
                ui.text_edit_singleline(&mut self.input);
                if ui.button("Enviar").clicked() && self.connected {
                    if let Some(stream_arc) = &self.stream {
                        let elem = parse_input_to_element(&self.input);
                        let msg = serialize_element(&elem);
                        let mut stream = stream_arc.lock().unwrap();
                        if let Err(e) = stream.write_all(msg.as_bytes()) {
                            self.log.lock().unwrap().push_str(&format!("[ERROR] {}\n", e));
                        }
                        self.input.clear();
                    }
                }
            });

            ui.separator();

            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.label(&*self.log.lock().unwrap());
            });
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

fn main() {
    let options = NativeOptions::default();
    run_native(
        "RustiDocs Cliente",
        options,
        Box::new(|_cc| Box::new(RedisApp::default())),
    );
}
