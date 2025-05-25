//! Registro y definición de comandos disponibles en el servidor tipo Redis.
//!
//! Este módulo expone todos los comandos válidos, agrupados por tipo (strings, listas, sets),
//! y construye una tabla `HashMap<String, CommandHandler>` que permite despachar dinámicamente
//! el comando solicitado por un cliente.
use crate::infrastructure::Infrastructure;
use crate::redis_commands::string_commands::{handle_del, handle_get, handle_ping, handle_set};
use crate::server_logger::Event;
use common::element::Element;
use std::sync::mpsc::Sender;
use std::sync::{Arc, RwLock};

/// Tipo de función que maneja un comando.
/// Toma un `Element` con los argumentos y una referencia mutable a la base de datos.
pub type CommandHandler =
    fn(&Element, Arc<RwLock<Infrastructure>>, Sender<Event>, client_id: usize) -> Element;

/// Módulo con comandos para listas (`LPUSH`, `LPOP`, `LRANGE`).
pub mod list_commands;

/// Módulo con comandos Pub/Sub (`SUBSCRIBE`, `PUBLISH`, etc.).
pub mod pubsub;
/// Módulo con comandos para conjuntos (`SADD`, `SREM`, etc.).
pub mod set_commands;
/// Módulo con comandos de strings (`SET`, `GET`, `DEL`, etc.).
pub mod string_commands;

pub fn get_command_handler(command: String) -> Option<CommandHandler> {
    match command.as_str() {
        //strings
        "PING" => Some(handle_ping),
        "SET" => Some(handle_set),
        "GET" => Some(handle_get),
        "DEL" => Some(handle_del),
        "GETSET" => Some(string_commands::handle_getset),
        "STRLEN" => Some(string_commands::handle_strlen),
        "MGET" => Some(string_commands::handle_mget),
        "MSET" => Some(string_commands::handle_mset),
        //listas
        "LPUSH" => Some(list_commands::handle_lpush),
        "LPOP" => Some(list_commands::handle_lpop),
        "LRANGE" => Some(list_commands::handle_lrange),
        //sets
        "SADD" => Some(set_commands::handle_sadd),
        "SREM" => Some(set_commands::handle_srem),
        "SMEMBERS" => Some(set_commands::handle_smembers),
        "SISMEMBER" => Some(set_commands::handle_sismember),
        "SCARD" => Some(set_commands::handle_scard),
        "SUNION" => Some(set_commands::handle_sunion),
        "SINTER" => Some(set_commands::handle_sinter),
        "SDIFF" => Some(set_commands::handle_sdiff),
        "SPOP" => Some(set_commands::handle_spop),
        _ => None,
    }
}
