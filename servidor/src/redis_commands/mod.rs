//! Registro y definición de comandos disponibles en el servidor tipo Redis.
//!
//! Este módulo expone todos los comandos válidos, agrupados por tipo (strings, listas, sets),
//! y construye una tabla `HashMap<String, CommandHandler>` que permite despachar dinámicamente
//! el comando solicitado por un cliente.
use crate::infrastructure::Infrastructure;
use crate::server_logger::Event;
use common::element::Element;
use std::collections::HashMap;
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

/// Construye la tabla de comandos disponibles, asociando el nombre (en mayúsculas)
/// a su handler correspondiente.
pub fn build_command_table() -> HashMap<String, CommandHandler> {
    let mut table: HashMap<String, CommandHandler> = HashMap::new();

    // Strings
    table.insert(
        "PING".into(),
        string_commands::handle_ping as CommandHandler,
    );
    table.insert("SET".into(), string_commands::handle_set as CommandHandler);
    table.insert("GET".into(), string_commands::handle_get as CommandHandler);
    table.insert("DEL".into(), string_commands::handle_del as CommandHandler);
    table.insert(
        "GETSET".into(),
        string_commands::handle_getset as CommandHandler,
    );
    table.insert(
        "STRLEN".into(),
        string_commands::handle_strlen as CommandHandler,
    );
    table.insert(
        "MGET".into(),
        string_commands::handle_mget as CommandHandler,
    );
    table.insert(
        "MSET".into(),
        string_commands::handle_mset as CommandHandler,
    );

    // Listas
    table.insert(
        "LPUSH".into(),
        list_commands::handle_lpush as CommandHandler,
    );
    table.insert("LPOP".into(), list_commands::handle_lpop as CommandHandler);
    table.insert(
        "LRANGE".into(),
        list_commands::handle_lrange as CommandHandler,
    );

    // Sets
    table.insert("SADD".into(), set_commands::handle_sadd as CommandHandler);
    table.insert("SREM".into(), set_commands::handle_srem as CommandHandler);
    table.insert(
        "SMEMBERS".into(),
        set_commands::handle_smembers as CommandHandler,
    );
    table.insert(
        "SISMEMBER".into(),
        set_commands::handle_sismember as CommandHandler,
    );
    table.insert("SCARD".into(), set_commands::handle_scard as CommandHandler);
    table.insert(
        "SUNION".into(),
        set_commands::handle_sunion as CommandHandler,
    );
    table.insert(
        "SINTER".into(),
        set_commands::handle_sinter as CommandHandler,
    );
    table.insert("SDIFF".into(), set_commands::handle_sdiff as CommandHandler);
    table.insert("SPOP".into(), set_commands::handle_spop as CommandHandler);

    table
}
