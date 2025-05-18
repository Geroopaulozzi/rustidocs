//! Tests para los comandos de listas: LPUSH, LRANGE y LPOP.

use common::element::Element;
use servidor::{
    infrastructure::Infrastructure,
    redis_commands::list_commands::{handle_lpop, handle_lpush, handle_lrange},
};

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
    let mut infra = Infrastructure::new();
    let reply = handle_lpush(&args, &mut infra);
    assert_eq!(reply, Element::Integer(2));

    let args_lr = Element::List(vec![
        Element::RedisString("LRANGE".into()),
        Element::RedisString("mylist".into()),
        Element::Integer(0),
        Element::Integer(-1),
    ]);
    let full = handle_lrange(&args_lr, &mut infra);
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
    let mut infra = Infrastructure::new();
    let args = Element::List(vec![
        Element::RedisString("LPUSH".into()),
        Element::RedisString("l".into()),
        Element::RedisString("1".into()),
        Element::RedisString("2".into()),
        Element::RedisString("3".into()),
    ]);
    handle_lpush(&args, &mut infra);

    let args_lr = Element::List(vec![
        Element::RedisString("LRANGE".into()),
        Element::RedisString("l".into()),
        Element::Integer(1),
        Element::Integer(2),
    ]);
    let slice = handle_lrange(&args_lr, &mut infra);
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
    let mut infra = Infrastructure::new();
    let args_push = Element::List(vec![
        Element::RedisString("LPUSH".into()),
        Element::RedisString("list".into()),
        Element::RedisString("x".into()),
        Element::RedisString("y".into()),
    ]);
    handle_lpush(&args_push, &mut infra);

    let args_pop = Element::List(vec![
        Element::RedisString("LPOP".into()),
        Element::RedisString("list".into()),
    ]);
    let first = handle_lpop(&args_pop, &mut infra);
    assert_eq!(first, Element::RedisString("y".into()));

    let second = handle_lpop(&args_pop, &mut infra);
    assert_eq!(second, Element::RedisString("x".into()));

    let third = handle_lpop(&args_pop, &mut infra);
    assert_eq!(third, Element::Binary(Vec::new()));
}
