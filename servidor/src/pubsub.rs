use crate::infrastructure::Infrastructure;
use std::{
    collections::HashMap,
    sync::{Mutex, mpsc},
};
use common::element::Element;
use common::serializer::serialize_element;

fn matches_simple_pattern(pattern: &str, channel: &str) -> bool {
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

/// Registro de suscripciones Pub/Sub con canales y patrones.
pub struct PubSubRegistry {
    pub channels: Mutex<HashMap<String, Vec<(usize, mpsc::Sender<String>)>>>,
    pub patterns: Mutex<HashMap<String, Vec<(usize, mpsc::Sender<String>)>>>,
}

impl PubSubRegistry {
    pub fn new() -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            patterns: Mutex::new(HashMap::new()),
        }
    }

    pub fn subscribe(
        &self,
        channel: &str,
        client_id: usize,
        tx: mpsc::Sender<String>,
    ) -> i32 {
        let mut ch = self.channels.lock().unwrap();
        let entry = ch.entry(channel.to_string()).or_default();
        entry.push((client_id, tx));
        entry.len() as i32
    }

    pub fn unsubscribe(&self, channel: &str, client_id: usize) -> i32 {
        let mut ch = self.channels.lock().unwrap();
        if let Some(entry) = ch.get_mut(channel) {
            entry.retain(|(id, _)| *id != client_id);
            entry.len() as i32
        } else {
            0
        }
    }

    pub fn psubscribe(
        &self,
        pattern: &str,
        client_id: usize,
        tx: mpsc::Sender<String>,
    ) -> i32 {
        let mut pat = self.patterns.lock().unwrap();
        let entry = pat.entry(pattern.to_string()).or_default();
        entry.push((client_id, tx));
        entry.len() as i32
    }

    pub fn punsubscribe(&self, pattern: &str, client_id: usize) -> i32 {
        let mut pat = self.patterns.lock().unwrap();
        if let Some(entry) = pat.get_mut(pattern) {
            entry.retain(|(id, _)| *id != client_id);
            entry.len() as i32
        } else {
            0
        }
    }

    pub fn publish(&self, channel: &str, message: &str) -> i32 {
        let payload = Element::List(vec![
            Element::RedisString("message".into()),
            Element::RedisString(channel.into()),
            Element::RedisString(message.into()),
        ]);
        let serialized = serialize_element(&payload);

        let mut count = 0;
        // Suscriptores directos
        {
            let ch = self.channels.lock().unwrap();
            if let Some(list) = ch.get(channel) {
                for (_id, tx) in list {
                    if tx.send(serialized.clone()).is_ok() {
                        count += 1;
                    }
                }
            }
        }
        // Suscriptores por patrón
        {
            let pat = self.patterns.lock().unwrap();
            for (pattern, list) in pat.iter() {
                if matches_simple_pattern(pattern, channel) {
                    for (_id, tx) in list {
                        if tx.send(serialized.clone()).is_ok() {
                            count += 1;
                        }
                    }
                }
            }
        }
        count as i32
    }
}

/// Contexto que se pasa a cada handler de Pub/Sub
pub struct PubSubContext<'a> {
    pub client_id: usize,
    pub pub_tx: &'a mpsc::Sender<String>,
    pub registry: &'a PubSubRegistry,
    pub my_channels: &'a mut Vec<String>,
    pub my_patterns: &'a mut Vec<String>,
}

/// Firma de los handlers de Pub/Sub: reciben el `Element`, la `Infrastructure`
/// y el contexto `PubSubContext`, y devuelven un `Element` como respuesta.
pub type PubSubHandler =
    fn(&Element, &mut Infrastructure, &mut PubSubContext<'_>) -> Element;

/// Construye la tabla de comandos Pub/Sub.
pub fn build_pubsub_table() -> HashMap<String, PubSubHandler> {
    let mut table: HashMap<String, PubSubHandler> = HashMap::new();
    table.insert("SUBSCRIBE".into(), handle_subscribe as PubSubHandler);
    table.insert("UNSUBSCRIBE".into(), handle_unsubscribe as PubSubHandler);
    table.insert("PSUBSCRIBE".into(), handle_psubscribe as PubSubHandler);
    table.insert("PUNSUBSCRIBE".into(), handle_punsubscribe as PubSubHandler);
    table.insert("PUBLISH".into(), handle_publish as PubSubHandler);
    table.insert("PUBSUB".into(), handle_pubsub as PubSubHandler);
    table
}

fn handle_subscribe(
    args: &Element,
    _infra: &mut Infrastructure,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let Element::RedisString(chan) = &items[1] {
            let count = ctx.registry.subscribe(chan, ctx.client_id, ctx.pub_tx.clone());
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
    _infra: &mut Infrastructure,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let Element::RedisString(chan) = &items[1] {
            let count = ctx.registry.unsubscribe(chan, ctx.client_id);
            ctx.my_channels.retain(|c| c != chan);
            Element::List(vec![
                Element::RedisString("unsubscribe".into()),
                Element::RedisString(chan.clone()),
                Element::Integer(count),
            ])
        } else {
            Element::ErrorType("ERR UNSUBSCRIBE canal invalido".into())
        }
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

fn handle_psubscribe(
    args: &Element,
    _infra: &mut Infrastructure,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let Element::RedisString(pat) = &items[1] {
            let count = ctx.registry.psubscribe(pat, ctx.client_id, ctx.pub_tx.clone());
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

fn handle_punsubscribe(
    args: &Element,
    _infra: &mut Infrastructure,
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

fn handle_publish(
    args: &Element,
    _infra: &mut Infrastructure,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    if let Element::List(items) = args {
        if let (Element::RedisString(chan), Element::RedisString(msg)) =
            (&items[1], &items[2])
        {
            Element::Integer(ctx.registry.publish(chan, msg))
        } else {
            Element::ErrorType("ERR PUBLISH argumentos invalidos".into())
        }
    } else {
        Element::ErrorType("ERR comando mal formado".into())
    }
}

fn handle_pubsub(
    _args: &Element,
    _infra: &mut Infrastructure,
    _ctx: &mut PubSubContext<'_>,
) -> Element {
    Element::ErrorType("ERR PUBSUB no implementado".into())
}
