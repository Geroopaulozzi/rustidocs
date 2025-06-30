//! Tests para los comandos de listas: LPUSH, LRANGE y LPOP.

use common::element::Element;
use servidor::server_logger::ServerLogger;
use servidor::{
    infrastructure::Infrastructure,
    redis_commands::list_commands::{handle_lpop, handle_lpush, handle_lrange},
};
use std::sync::{Arc, RwLock};

/// Verifica que `LPUSH` agrega correctamente los elementos y devuelve la longitud final.
/// Luego usa `LRANGE` para confirmar que los elementos están en orden correcto (último primero).
#[test]
fn test_lpush_returns_length_and_builds_list() {
    let args = Element::List(vec![
        Element::RedisString("LPUSH".into()),
        Element::RedisString("mylist".into()),
        Element::RedisString("a".into()),
        Element::RedisString("b".into()),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let db_clone = infra.clone();
    let reply = handle_lpush(&args, infra, logger_sender, 20);
    assert_eq!(reply, Element::Integer(2));

    let args_lr = Element::List(vec![
        Element::RedisString("LRANGE".into()),
        Element::RedisString("mylist".into()),
        Element::Integer(0),
        Element::Integer(-1),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let full = handle_lrange(&args_lr, db_clone, logger_sender, 20);
    assert_eq!(
        full,
        Element::List(vec![
            Element::RedisString("b".into()),
            Element::RedisString("a".into()),
        ])
    );
}

/// Verifica que `LRANGE` devuelve correctamente un subrango parcial de una lista.
#[test]
fn test_lrange_partial() {
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let db_clone = infra.clone();
    let args = Element::List(vec![
        Element::RedisString("LPUSH".into()),
        Element::RedisString("l".into()),
        Element::RedisString("1".into()),
        Element::RedisString("2".into()),
        Element::RedisString("3".into()),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    handle_lpush(&args, infra, logger_sender, 20);

    let args_lr = Element::List(vec![
        Element::RedisString("LRANGE".into()),
        Element::RedisString("l".into()),
        Element::Integer(1),
        Element::Integer(2),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let slice = handle_lrange(&args_lr, db_clone, logger_sender, 20);
    assert_eq!(
        slice,
        Element::List(vec![
            Element::RedisString("2".into()),
            Element::RedisString("1".into()),
        ])
    );
}

/// Verifica que `LPOP` elimina los elementos en orden correcto
/// y que devuelve nil (Binary vacía) al intentar sacar de una lista vacía.
#[test]
fn test_lpop_sequence_and_nil() {
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let db_clone = infra.clone();
    let db_clone2 = infra.clone();
    let db_clone3 = infra.clone();
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let args_push = Element::List(vec![
        Element::RedisString("LPUSH".into()),
        Element::RedisString("list".into()),
        Element::RedisString("x".into()),
        Element::RedisString("y".into()),
    ]);

    handle_lpush(&args_push, infra, logger_sender, 20);

    let args_pop = Element::List(vec![
        Element::RedisString("LPOP".into()),
        Element::RedisString("list".into()),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let first = handle_lpop(&args_pop, db_clone, logger_sender.clone(), 20);
    assert_eq!(first, Element::RedisString("y".into()));

    let second = handle_lpop(&args_pop, db_clone2, logger_sender.clone(), 20);
    assert_eq!(second, Element::RedisString("x".into()));

    let third = handle_lpop(&args_pop, db_clone3, logger_sender.clone(), 20);
    assert_eq!(third, Element::Binary(Vec::new()));
}
