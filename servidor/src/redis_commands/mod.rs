use crate::infrastructure::Infrastructure;
use common::element::Element;
use std::collections::HashMap;

pub type CommandHandler = fn(&Element, &mut Infrastructure) -> Element;

pub mod list_commands;
pub mod pubsub;
pub mod set_commands;
pub mod string_commands;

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

    table
}
