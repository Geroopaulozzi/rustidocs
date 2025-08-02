//! Módulo que implementa la funcionalidad de Pub/Sub del servidor Redis.
//!
//! Permite que clientes se suscriban a canales o patrones, y que otros clientes
//! publiquen mensajes a esos canales. Los mensajes se distribuyen a través de
//! `mpsc::Sender` por cliente. El sistema soporta tanto suscripción directa
//! (`SUBSCRIBE`) como patrones (`PSUBSCRIBE`).

use crate::cluster::bus::Mensaje;
use crate::cluster::cluster_bus::ClusterBus;
use crate::cluster::nodo_info::NodoInfo;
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

    for seg in &parts[1..parts.len().saturating_sub(1)] {
        if seg.is_empty() {
            continue;
        }
        if let Some(pos) = channel[start..].find(seg) {
            start += pos + seg.len();
        } else {
            return false;
        }
    }

    if let Some(last) = parts.last() {
        if !last.is_empty() && !channel.ends_with(last) {
            return false;
        }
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
            Err(_) => {
                // Si ocurre un PoisonError, devolvemos 0 como indicador de que no se suscribió
                0
            }
        }
    }

    /// Desuscribe un cliente de un canal.
    pub fn unsubscribe(&self, channel: &str, client_id: usize) -> i32 {
        println!(
            "[DEBUG] Intentando desuscribir client_id={} del canal '{}'",
            client_id, channel
        );

        let lock_result = self.channels.lock();
        match lock_result {
            Ok(mut ch) => {
                if let Some(entry) = ch.get_mut(channel) {
                    let before = entry.len();
                    println!(
                        "[DEBUG] Canal '{}' encontrado. Subscripciones antes: {}",
                        channel, before
                    );
                    entry.retain(|(id, _)| *id != client_id);
                    let after = entry.len();
                    println!("[DEBUG] Subscripciones después: {}", after);
                    after as i32
                } else {
                    println!("[DEBUG] Canal '{}' no encontrado.", channel);
                    0
                }
            }
            Err(e) => {
                println!("[ERROR] No se pudo obtener el lock de canales: {:?}", e);
                0
            }
        }
    }

    /// Suscribe un cliente a un patrón.
    pub fn psubscribe(&self, pattern: &str, client_id: usize, tx: mpsc::Sender<String>) -> i32 {
        match self.patterns.lock() {
            Ok(mut pat) => {
                let entry = pat.entry(pattern.to_string()).or_default();
                entry.push((client_id, tx));
                entry.len() as i32
            }
            Err(_) => {
                // En caso de error al obtener el lock, devolvemos 0 para indicar que no se suscribió
                0
            }
        }
    }

    /// Desuscribe un cliente de un patrón.
    pub fn punsubscribe(&self, pattern: &str, client_id: usize) -> i32 {
        match self.patterns.lock() {
            Ok(mut pat) => {
                if let Some(entry) = pat.get_mut(pattern) {
                    entry.retain(|(id, _)| *id != client_id);
                    entry.len() as i32
                } else {
                    0
                }
            }
            Err(_) => {
                // En caso de error de lock, devolvemos 0
                0
            }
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

        let mut count = 0;

        // Lock de canales
        if let Ok(ch) = self.channels.lock() {
            if let Some(list) = ch.get(channel) {
                for (_id, tx) in list {
                    if tx.send(serialized.clone()).is_ok() {
                        count += 1;
                    }
                }
            }
        }

        // Lock de patrones
        if let Ok(pat) = self.patterns.lock() {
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

        count
    }
}

impl Default for PubSubRegistry {
    fn default() -> Self {
        Self::new()
    }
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
    pub bus: &'a ClusterBus,
    pub nodo_id: &'a str,
    pub tabla_nodos: &'a HashMap<String, NodoInfo>,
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

/// Handler para el comando UNSUBSCRIBE.
fn handle_unsubscribe(
    args: &Element,
    _infra: Arc<RwLock<Infrastructure>>,
    ctx: &mut PubSubContext<'_>,
) -> Element {
    println!("[DEBUG] handle_unsubscribe llamado con args: {:?}", args);

    if let Element::List(items) = args {
        let mut result = Vec::new();

        // Si no se pasa ningún canal, desuscribimos de todos los que tenga.
        let channels_to_unsubscribe: Vec<String> = if items.len() < 2 {
            println!("[DEBUG] UNSUBSCRIBE sin argumentos. Desuscribiendo de todos los canales.");
            ctx.my_channels.clone()
        } else {
            // Desuscribimos de los canales que se pasen como argumentos
            items
                .iter()
                .skip(1)
                .filter_map(|e| {
                    if let Element::RedisString(c) = e {
                        Some(c.clone())
                    } else {
                        println!("[WARN] Argumento inválido en UNSUBSCRIBE: {:?}", e);
                        None
                    }
                })
                .collect()
        };

        for chan in &channels_to_unsubscribe {
            println!(
                "[DEBUG] Desuscribiendo canal '{}', client_id={}",
                chan, ctx.client_id
            );
            let count = ctx.registry.unsubscribe(chan, ctx.client_id);
            ctx.my_channels.retain(|c| c != chan);
            result.push(Element::List(vec![
                Element::RedisString("unsubscribe".into()),
                Element::RedisString(chan.clone()),
                Element::Integer(count),
            ]));
        }

        Element::List(result)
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
        if let (Some(Element::RedisString(chan)), Some(Element::RedisString(msg))) =
            (items.get(1), items.get(2))
        {
            let local_count = ctx.registry.dispatch(chan, msg);

            // ✅ Broadcast a otros nodos
            ctx.bus.broadcast(
                ctx.nodo_id,
                ctx.tabla_nodos,
                &&Mensaje::PubSubForward {
                    channel: chan.clone(),
                    message: msg.clone(),
                },
            );

            Element::Integer(local_count.into())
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
