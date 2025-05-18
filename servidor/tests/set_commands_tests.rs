//! Tests básicos para comandos de conjuntos (`SADD`, `SREM`, `SMEMBERS`, `SCARD`)
//!
//! Verifica funcionamiento esperado del manejo de sets sobre la infraestructura in-memory.

use servidor::{
    redis_commands::set_commands::*,
    infrastructure::Infrastructure,
};
use common::element::Element;
use std::collections::HashSet;

/// Crea un `Element::RedisString` desde un `&str`
fn make_element(s: &str) -> Element {
    Element::RedisString(s.to_string())
}

/// `SADD` sobre clave inexistente agrega elementos nuevos correctamente.
///
/// Espera que se creen solo los elementos únicos y que el resultado sea `Integer(2)`.
#[test]
fn test_sadd_new_key() {
    let mut infra = Infrastructure::new();
    let args = Element::List(vec![
        make_element("SADD"),
        make_element("frutas"),
        make_element("manzana"),
        make_element("pera"),
        make_element("manzana"),
    ]);
    let res = handle_sadd(&args, &mut infra);
    assert_eq!(res, Element::Integer(2));

    if let Some(Element::Set(set)) = infra.get("frutas") {
        let mut expected = HashSet::new();
        expected.insert(make_element("manzana"));
        expected.insert(make_element("pera"));
        assert_eq!(set, &expected);
    } else {
        panic!("La clave 'frutas' no existe como Set");
    }
}

/// `SADD` sobre una clave que contiene un tipo incorrecto devuelve un error.
#[test]
fn test_sadd_wrong_type() {
    let mut infra = Infrastructure::new();
    infra.insert("x".into(), Element::RedisString("hola".into()));
    let args = Element::List(vec![
        make_element("SADD"),
        make_element("x"),
        make_element("a"),
    ]);
    let res = handle_sadd(&args, &mut infra);
    assert!(matches!(res, Element::ErrorType(_)));
}

/// `SREM` elimina miembros existentes de un conjunto y deja los restantes.
///
/// Verifica que se elimine solo el miembro presente y que el conjunto quede con los correctos.
#[test]
fn test_srem_elements() {
    let mut infra = Infrastructure::new();
    let mut initial = HashSet::new();
    initial.insert(make_element("a"));
    initial.insert(make_element("b"));
    initial.insert(make_element("c"));
    infra.insert("mi_set".into(), Element::Set(initial));

    let args = Element::List(vec![
        make_element("SREM"),
        make_element("mi_set"),
        make_element("b"),
        make_element("d"), // no existe
    ]);
    let res = handle_srem(&args, &mut infra);
    assert_eq!(res, Element::Integer(1)); // solo b fue eliminado

    if let Some(Element::Set(set)) = infra.get("mi_set") {
        let mut expected = HashSet::new();
        expected.insert(make_element("a"));
        expected.insert(make_element("c"));
        assert_eq!(set, &expected);
    } else {
        panic!("mi_set no es un Set");
    }
}

/// `SMEMBERS` y `SCARD` sobre conjuntos vacíos y llenos devuelven valores esperados.
///
/// Este test cubre ambos comandos en estado vacío y luego con elementos agregados.
#[test]
fn test_smembers_and_scard() {
    let mut infra = Infrastructure::new();

    // Estado inicial: clave no existe
    let args_sm = Element::List(vec![make_element("SMEMBERS"), make_element("vacio")]);
    let res_sm = handle_smembers(&args_sm, &mut infra);
    assert_eq!(res_sm, Element::Set(HashSet::new()));

    let args_sc = Element::List(vec![make_element("SCARD"), make_element("vacio")]);
    let res_sc = handle_scard(&args_sc, &mut infra);
    assert_eq!(res_sc, Element::Integer(0));

    // Agregar miembros al set
    let _ = handle_sadd(
        &Element::List(vec![
            make_element("SADD"),
            make_element("vacio"),
            make_element("x"),
            make_element("y"),
        ]),
        &mut infra,
    );

    // Verificar SMEMBERS devuelve los nuevos miembros
    let res_sm2 = handle_smembers(&args_sm, &mut infra);
    if let Element::Set(set) = res_sm2 {
        let mut expected = HashSet::new();
        expected.insert(make_element("x"));
        expected.insert(make_element("y"));
        assert_eq!(set, expected);
    } else {
        panic!("SMEMBERS no devolvió Set");
    }

    // Verificar SCARD devuelve el tamaño 2
    let res_sc2 = handle_scard(&args_sc, &mut infra);
    assert_eq!(res_sc2, Element::Integer(2));
}
