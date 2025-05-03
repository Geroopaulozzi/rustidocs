use std::collections::HashMap;
use std::sync::{Mutex, mpsc};
use common::element::Element;
use common::serializer::serialize_element;

pub struct PubSubRegistry {
    channels: Mutex<HashMap<String, Vec<(usize, mpsc::Sender<String>)>>>,
}

impl PubSubRegistry {
    pub fn new() -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
        }
    }

    /// Se suscribe client_id al canal channel.
    /// Devuelve la cantidad total de suscriptores en ese canal tras la operación.
    pub fn subscribe(&self, channel: &str, client_id: usize, tx: mpsc::Sender<String>) -> i32 {
        let mut subs = self.channels.lock().unwrap();
        let entry = subs.entry(channel.to_string()).or_default();
        entry.push((client_id, tx));
        entry.len() as i32
    }

    /// Se desuscribe el client_id de channel. Devuelve la cantidad restante.
    pub fn unsubscribe(&self, channel: &str, client_id: usize) -> i32 {
        let mut subs = self.channels.lock().unwrap();
        if let Some(entry) = subs.get_mut(channel) {
            entry.retain(|(id, _)| *id != client_id);
            entry.len() as i32
        } else {
            0
        }
    }

    /// Publica mensaje completo en channel, reenviándolo a los suscriptores de ese canal.
    /// Retorna cuántos clientes recibieron el mensaje.
    pub fn publish(&self, channel: &str, message: &str) -> i32 {
        let payload = Element::List(vec![
            Element::RedisString("message".into()),
            Element::RedisString(channel.into()),
            Element::RedisString(message.into()),
        ]);
        let serialized = serialize_element(&payload);

        let mut count = 0;
        let subs = self.channels.lock().unwrap();
        if let Some(senders) = subs.get(channel) {
            for (_client_id, tx) in senders {
                if tx.send(serialized.clone()).is_ok() {
                    count += 1;
                }
            }
        }
        count as i32
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn test_subscribe_and_publish() {
        let registry = PubSubRegistry::new();
        let (tx1, rx1) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();

        // Nos inventamos client_ids 1 y 2
        assert_eq!(registry.subscribe("chan", 1, tx1), 1);
        assert_eq!(registry.subscribe("chan", 2, tx2), 2);

        let sent = registry.publish("chan", "hola mundo");
        assert_eq!(sent, 2);
        assert!(rx1.recv().unwrap().contains("hola mundo"));
        assert!(rx2.recv().unwrap().contains("hola mundo"));
    }

    #[test]
    fn test_unsubscribe() {
        let registry = PubSubRegistry::new();
        let (tx1, _rx1) = mpsc::channel();
        let (tx2, _rx2) = mpsc::channel();

        assert_eq!(registry.subscribe("chan", 1, tx1), 1);
        assert_eq!(registry.subscribe("chan", 2, tx2), 2);

        // Solo quitamos al client 1
        assert_eq!(registry.unsubscribe("chan", 1), 1);

        // Ahora al publicar, solo llega al client 2
        let sent = registry.publish("chan", "adiós");
        assert_eq!(sent, 1);
    }
}
