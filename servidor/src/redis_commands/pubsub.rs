//! Módulo que implementa la funcionalidad de Pub/Sub del servidor Redis.
//!
//! Permite que clientes se suscriban a canales o patrones, y que otros clientes
//! publiquen mensajes a esos canales. Los mensajes se distribuyen a través de
//! `mpsc::Sender` por cliente. El sistema soporta tanto suscripción directa
//! (`SUBSCRIBE`) como patrones (`PSUBSCRIBE`).

use crate::infrastructure::Infrastructure;
use common::element::Element;
use std::sync::{Arc, RwLock};
use std::{
    collections::HashMap,
    sync::{Mutex, mpsc},
};

type Subscribers = Vec<(usize, mpsc::Sender<String>)>;
type SubscriptionMap = Mutex<HashMap<String, Subscribers>>;

/// Verifica si un patrón simple (con '*') coincide con un canal dado.
///
/// Esta función implementa coincidencia básica tipo wildcard (`*`) para
/// patrones como `"doc:*"` o `"user:*:edit"`.
pub fn matches_simple_pattern(pattern: &str, channel: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == channel;
    }
    let mut start = 0;
    if !parts[0].is_empty() {
        if !channel.starts_with(parts[0]) {
            return false;
        }
        start = parts[0].len();
    }
    for seg in &parts[1..parts.len() - 1] {
        if seg.is_empty() {
            continue;
        }
        if let Some(pos) = channel[start..].find(seg) {
            start += pos + seg.len();
        } else {
            return false;
        }
    }
    let last = parts.last().unwrap();
    if !last.is_empty() && !channel.ends_with(last) {
        return false;
    }
    true
}

/// Registro central de suscripciones Pub/Sub.
///
/// Almacena suscripciones por canal y por patrón, permitiendo que múltiples
/// clientes escuchen mensajes publicados por otros clientes.
pub struct PubSubRegistry {
    /// Mapa de canal → lista de (client_id, sender)
    pub channels: SubscriptionMap,
    /// Mapa de patrón → lista de (client_id, sender)
    pub patterns: SubscriptionMap,
}

impl PubSubRegistry {
    /// Crea una nueva instancia del registro.
    pub fn new() -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            patterns: Mutex::new(HashMap::new()),
        }
    }

    /// Suscribe un cliente a un canal específico.
    pub fn subscribe(&self, channel: &str, client_id: usize, tx: mpsc::Sender<String>) -> i32 {
        match self.channels.lock() {
            Ok(mut ch) => {
                let entry = ch.entry(channel.to_string()).or_default();
                entry.push((client_id, tx));
                entry.len() as i32
            }
            Err(e) => {
                eprintln!("Error: mutex channels envenenado al subscribir: {}", e);
                0
            }
        }
    }
    /// Desuscribe un cliente de un canal.
    pub fn unsubscribe(&self, channel: &str, client_id: usize) -> i32 {
        let ch_lock = self.channels.lock();
        if let Ok(mut ch) = ch_lock {
            if let Some(entry) = ch.get_mut(channel) {
                entry.retain(|(id, _)| *id != client_id);
                entry.len() as i32
            } else {
                0
            }
        } else {
            eprintln!("Error: mutex channels envenenado al intentar desuscribir.");
            0
        }
    }

    /// Suscribe un cliente a un patrón.
    pub fn psubscribe(&self, pattern: &str, client_id: usize, tx: mpsc::Sender<String>) -> i32 {
        let mut pat = self.patterns.lock().unwrap();
        let entry = pat.entry(pattern.to_string()).or_default();
        entry.push((client_id, tx));
        entry.len() as i32
    }

    /// Desuscribe un cliente de un patrón.
    pub fn punsubscribe(&self, pattern: &str, client_id: usize) -> i32 {
        let mut pat = self.patterns.lock().unwrap();
        if let Some(entry) = pat.get_mut(pattern) {
            entry.retain(|(id, _)| *id != client_id);
            entry.len() as i32
        } else {
            0
        }
    }

    /// Método usado solo por el hilo global para distribuir mensajes a clientes.
    pub fn dispatch(&self, channel: &str, message: &str) -> i32 {
        let payload = Element::List(vec![
            Element::RedisString("message".into()),
            Element::RedisString(channel.into()),
            Element::RedisString(message.into()),
        ]);
        let serialized = common::serializer::serialize_element(&payload);
        eprintln!(
            "[DEBUG] Dispatching to channel '{}': {:?}",
            channel, message
        );

        let mut count = 0;

        if let Ok(mut ch) = self.channels.lock() {
            if let Some(list) = ch.get_mut(channel) {
                let removed = list.len();
                count += limpiar_senders(list, &serialized);
                eprintln!(
                    "[DEBUG] Channel '{}': {} senders -> {} vivos",
                    channel,
                    removed,
                    list.len()
                );
            }
        }

        if let Ok(mut pat) = self.patterns.lock() {
            for (pat_str, list) in pat.iter_mut() {
                let before = list.len();
                let added = limpiar_senders(list, &serialized);
                count += added;
                eprintln!(
                    "[DEBUG] Pattern '{}': {} senders -> {} vivos",
                    pat_str,
                    before,
                    list.len()
                );
            }
        }

        count
    }
}

impl Default for PubSubRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn limpiar_senders(list: &mut Vec<(usize, mpsc::Sender<String>)>, msg: &str) -> i32 {
    let mut count = 0;
    list.retain(|(_id, tx)| {
        match tx.send(msg.to_string()) {
            Ok(_) => {
                count += 1;
                true
            }
            Err(_) => false, // Elimina el sender roto sin panic
        }
    });
    count
}
/// Contexto que se pasa a cada handler de comando Pub/Sub.
///
/// Incluye el ID del cliente, los canales y patrones a los que está suscripto,
/// y el `Sender` para enviarle mensajes.
pub struct PubSubContext<'a> {
    pub client_id: usize,
    pub write_tx: &'a mpsc::Sender<String>,
    pub global_pub_tx: &'a mpsc::Sender<(String, String)>,
    pub registry: &'a PubSubRegistry,
    pub my_channels: &'a mut Vec<String>,
    pub my_patterns: &'a mut Vec<String>,
}

/// Alias para definir la firma de los handlers Pub/Sub.
pub type PubSubHandler =
    fn(&Element, Arc<RwLock<Infrastructure>>, &mut PubSubContext<'_>) -> Element;

pub fn get_pubsub_handler(command: String) -> Option<PubSubHandler> {
    match command.as_str() {
        "SUBSCRIBE" => Some(handle_subscribe),
        "UNSUBSCRIBE" => Some(handle_unsubscribe),
        "PSUBSCRIBE" => Some(handle_psubscribe),
        "PUNSUBSCRIBE" => Some(handle_punsubscribe),
        "PUBLISH" => Some(handle_publish),
        "PUBSUB" => Some(handle_pubsub),
        _ => None,
    }
}

// ===============================
// HANDLERS
// ===============================

/// Handler para el comando SUBSCRIBE.
fn handle_subscribe(
    args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let Element::RedisString(chan) = &items[1] {
            let count = ctx
                .registry
                .subscribe(chan, ctx.client_id, ctx.write_tx.clone());
            ctx.my_channels.push(chan.clone());
            Element::List(vec![
                Element::RedisString("subscribe".into()),
                Element::RedisString(chan.clone()),
                Element::Integer(count),
            ])
        } else {
            Element::ErrorType("ERR SUBSCRIBE canal invalido".into())
        }
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

fn handle_unsubscribe(
    args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        let mut respuestas = Vec::new();

        // Si hay argumentos, se desuscribe de esos canales
        if items.len() > 1 {
            for item in items.iter().skip(1) {
                if let Element::RedisString(chan) = item {
                    let count = ctx.registry.unsubscribe(chan, ctx.client_id);
                    ctx.my_channels.retain(|c| c != chan);

                    respuestas.push(Element::List(vec![
                        Element::RedisString("unsubscribe".into()),
                        Element::RedisString(chan.clone()),
                        Element::Integer(count),
                    ]));
                } else {
                    respuestas.push(Element::ErrorType("ERR UNSUBSCRIBE canal invalido".into()));
                }
            }
        } else {
            // Sin argumentos → desuscribir de todos los canales
            let canales = ctx.my_channels.drain(..).collect::<Vec<_>>();
            for chan in canales {
                let count = ctx.registry.unsubscribe(&chan, ctx.client_id);
                respuestas.push(Element::List(vec![
                    Element::RedisString("unsubscribe".into()),
                    Element::RedisString(chan),
                    Element::Integer(count),
                ]));
            }
        }

        Element::List(respuestas)
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

/// Handler para el comando PSUBSCRIBE.
fn handle_psubscribe(
    args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let Element::RedisString(pat) = &items[1] {
            let count = ctx
                .registry
                .psubscribe(pat, ctx.client_id, ctx.write_tx.clone());
            ctx.my_patterns.push(pat.clone());
            Element::List(vec![
                Element::RedisString("psubscribe".into()),
                Element::RedisString(pat.clone()),
                Element::Integer(count),
            ])
        } else {
            Element::ErrorType("ERR PSUBSCRIBE patron invalido".into())
        }
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

/// Handler para el comando PUNSUBSCRIBE.
fn handle_punsubscribe(
    args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let Element::RedisString(pat) = &items[1] {
            let count = ctx.registry.punsubscribe(pat, ctx.client_id);
            ctx.my_patterns.retain(|p| p != pat);
            Element::List(vec![
                Element::RedisString("punsubscribe".into()),
                Element::RedisString(pat.clone()),
                Element::Integer(count),
            ])
        } else {
            Element::ErrorType("ERR PUNSUBSCRIBE patron invalido".into())
        }
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

/// Handler para el comando PUBLISH.
fn handle_publish(
    args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let (Element::RedisString(chan), Element::RedisString(msg)) = (&items[1], &items[2]) {
            // En lugar de enviar al hilo dispatcher, enviamos directamente usando `dispatch`
            let count = ctx.registry.dispatch(chan, msg);
            Element::Integer(count)
        } else {
            Element::ErrorType("ERR PUBLISH argumentos invalidos".into())
        }
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

/// Handler no implementado para el comando PUBSUB.
fn handle_pubsub(
    _args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    _ctx: &mut PubSubContext<'_>,
) -> Element {
    Element::ErrorType("ERR PUBSUB no implementado".into())
}
