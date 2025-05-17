use std::{
    io::{BufReader, Read},
    net::TcpStream,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use common::element::Element;
use servidor::parser::parse_element;

pub fn start_reader_thread(
    stream: Arc<Mutex<TcpStream>>,
    global_log: Arc<Mutex<String>>,
    channels: Arc<Mutex<std::collections::HashMap<String, Vec<String>>>>,
) {
    thread::spawn(move || {
        let mut reader = BufReader::new(
            stream.lock().unwrap().try_clone().unwrap(),
        );
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            if let Ok(n) = reader.read(&mut tmp) {
                if n > 0 {
                    buf.extend_from_slice(&tmp[..n]);
                    while let Ok(Some(elem)) = parse_element(&mut buf) {
                        handle_server_message(
                            elem,
                            &global_log,
                            &channels,
                        );
                    }
                }
            }
            thread::sleep(Duration::from_millis(50));
        }
    });
}

/// Extrae lógica de procesamiento de mensajes Pub/Sub y respuestas
pub fn handle_server_message(
    elem: Element,
    global_log: &Arc<Mutex<String>>,
    channels: &Arc<Mutex<std::collections::HashMap<String, Vec<String>>>>,
) {
    match elem {
        Element::List(items) => {
            if let Some(Element::RedisString(cmd)) = items.get(0) {
                let lower = cmd.to_lowercase();
                match lower.as_str() {
                    "subscribe" => {
                        let chan = crate::utils::extract_str(&items, 1).to_string();
                        channels
                            .lock().unwrap()
                            .entry(chan.clone())
                            .or_insert_with(Vec::new);
                        global_log
                            .lock().unwrap()
                            .push_str(&format!("[SUBSCRIBED] {}\n", chan));
                    }
                    "unsubscribe" => {
                        let chan = crate::utils::extract_str(&items, 1).to_string();
                        channels.lock().unwrap().remove(&chan);
                        global_log
                            .lock().unwrap()
                            .push_str(&format!("[UNSUBSCRIBED] {}\n", chan));
                    }
                    "message" => {
                        let chan = crate::utils::extract_str(&items, 1).to_string();
                        let msg = crate::utils::extract_str(&items, 2).to_string();
                        if let Some(vec) = channels.lock().unwrap().get_mut(&chan) {
                            vec.push(msg.clone());
                        }
                        global_log
                            .lock().unwrap()
                            .push_str(&format!("[PUB] {} ← {}\n", chan, msg));
                    }
                    other => {
                        global_log
                            .lock().unwrap()
                            .push_str(&format!("[CMD {}] {:?}\n", other, items));
                    }
                }
            }
        }
        Element::Integer(i) => {
            global_log
                .lock().unwrap()
                .push_str(&format!("[INT] {}\n", i));
        }
        other => {
            global_log
                .lock().unwrap()
                .push_str(&format!("[RESP] {:?}\n", other));
        }
    }
}
