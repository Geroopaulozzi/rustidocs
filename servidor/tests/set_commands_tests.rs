//! Pruebas unitarias para comandos tipo SET (SADD, SREM, SMEMBERS, etc.)
//!
//! Cada test inicializa una instancia independiente de `Infrastructure`
//! protegida con `Arc<RwLock<>>`, lo que permite evaluar correctamente
//! el comportamiento en un entorno compartido y simular concurrencia controlada.

use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use common::element::Element;
use servidor::server_logger::ServerLogger;
use servidor::{infrastructure::Infrastructure, redis_commands::set_commands::*};

fn make_element(s: &str) -> Element {
    Element::RedisString(s.to_string())
}

#[test]
fn test_sadd_new_key() {
    // Crea un conjunto nuevo con elementos duplicados
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let args = Element::List(vec![
        make_element("SADD"),
        make_element("colores"),
        make_element("rojo"),
        make_element("verde"),
        make_element("rojo"),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_sadd(&args, infra.clone(), logger_sender, 20);
    assert_eq!(res, Element::Integer(2));

    // Verifica contenido final
    let db = infra.read().unwrap();
    let set = db.get("colores").unwrap();
    if let Element::Set(set) = set {
        let mut expected = HashSet::new();
        expected.insert(make_element("rojo"));
        expected.insert(make_element("verde"));
        assert_eq!(set, &expected);
    } else {
        panic!("Esperado Set en 'colores'");
    }
}

#[test]
fn test_srem_removes_elements() {
    // Elimina elementos de un conjunto, incluyendo uno inexistente
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    {
        let mut db = infra.write().unwrap();
        db.insert(
            "letras".into(),
            Element::Set(["a", "b", "c"].into_iter().map(make_element).collect()),
        );
    }

    let args = Element::List(vec![
        make_element("SREM"),
        make_element("letras"),
        make_element("b"),
        make_element("z"),
    ]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res = handle_srem(&args, infra.clone(), logger_sender, 20);
    assert_eq!(res, Element::Integer(1));

    // Confirma estado final
    let db = infra.read().unwrap();
    if let Some(Element::Set(set)) = db.get("letras") {
        let expected = ["a", "c"]
            .into_iter()
            .map(make_element)
            .collect::<HashSet<_>>();
        assert_eq!(set, &expected);
    }
}

#[test]
fn test_smembers_and_scard_behavior() {
    // Verifica comportamiento con conjunto vacío e inexistente
    let infra = Arc::new(RwLock::new(Infrastructure::new()));

    let args_smembers = Element::List(vec![make_element("SMEMBERS"), make_element("x")]);
    let args_scard = Element::List(vec![make_element("SCARD"), make_element("x")]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    assert_eq!(
        handle_smembers(&args_smembers, infra.clone(), logger_sender.clone(), 20),
        Element::Set(HashSet::new())
    );
    assert_eq!(
        handle_scard(&args_scard, infra.clone(), logger_sender, 20),
        Element::Integer(0)
    );

    // Agrega y vuelve a verificar
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let _ = handle_sadd(
        &Element::List(vec![
            make_element("SADD"),
            make_element("x"),
            make_element("uno"),
            make_element("dos"),
        ]),
        infra.clone(),
        logger_sender,
        20,
    );
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    if let Element::Set(set) =
        handle_smembers(&args_smembers, infra.clone(), logger_sender.clone(), 20)
    {
        assert_eq!(set.len(), 2);
    }
    assert_eq!(
        handle_scard(&args_scard, infra.clone(), logger_sender, 20),
        Element::Integer(2)
    );
}

#[test]
fn test_sismember_verification() {
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();

    let _ = handle_sadd(
        &Element::List(vec![
            make_element("SADD"),
            make_element("vocales"),
            make_element("a"),
        ]),
        infra.clone(),
        logger_sender.clone(),
        20,
    );
    let args_yes = Element::List(vec![
        make_element("SISMEMBER"),
        make_element("vocales"),
        make_element("a"),
    ]);
    let args_no = Element::List(vec![
        make_element("SISMEMBER"),
        make_element("vocales"),
        make_element("e"),
    ]);
    assert_eq!(
        handle_sismember(&args_yes, infra.clone(), logger_sender.clone(), 20),
        Element::Integer(1)
    );
    assert_eq!(
        handle_sismember(&args_no, infra.clone(), logger_sender, 20),
        Element::Integer(0)
    );
}

#[test]
fn test_sunion_and_sinter_and_sdiff() {
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let _ = handle_sadd(
        &Element::List(vec![
            make_element("SADD"),
            make_element("a"),
            make_element("1"),
            make_element("2"),
        ]),
        infra.clone(),
        logger_sender.clone(),
        20,
    );
    let _ = handle_sadd(
        &Element::List(vec![
            make_element("SADD"),
            make_element("b"),
            make_element("2"),
            make_element("3"),
        ]),
        infra.clone(),
        logger_sender.clone(),
        20,
    );

    let sunion = Element::List(vec![
        make_element("SUNION"),
        make_element("a"),
        make_element("b"),
    ]);
    let sinter = Element::List(vec![
        make_element("SINTER"),
        make_element("a"),
        make_element("b"),
    ]);
    let sdiff = Element::List(vec![
        make_element("SDIFF"),
        make_element("a"),
        make_element("b"),
    ]);

    let res_union = handle_sunion(&sunion, infra.clone(), logger_sender.clone(), 20);
    let res_inter = handle_sinter(&sinter, infra.clone(), logger_sender.clone(), 20);
    let res_diff = handle_sdiff(&sdiff, infra.clone(), logger_sender.clone(), 20);

    if let Element::Set(set) = res_union {
        assert_eq!(set.len(), 3);
    }
    if let Element::Set(set) = res_inter {
        let expected: HashSet<_> = ["2"].into_iter().map(make_element).collect();
        assert_eq!(set, expected);
    }
    if let Element::Set(set) = res_diff {
        let expected: HashSet<_> = ["1"].into_iter().map(make_element).collect();
        assert_eq!(set, expected);
    }
}

#[test]
fn test_spop_behavior() {
    let infra = Arc::new(RwLock::new(Infrastructure::new()));
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let _ = handle_sadd(
        &Element::List(vec![
            make_element("SADD"),
            make_element("pop_set"),
            make_element("x"),
            make_element("y"),
            make_element("z"),
        ]),
        infra.clone(),
        logger_sender.clone(),
        20,
    );

    // Extrae un solo elemento
    let args1 = Element::List(vec![make_element("SPOP"), make_element("pop_set")]);
    let logger = ServerLogger::new("".to_string(), false);
    let logger_sender = logger.get_sender();
    let res1 = handle_spop(&args1, infra.clone(), logger_sender.clone(), 20);
    assert!(matches!(res1, Element::RedisString(_) | Element::Binary(_)));

    // Extrae 2 elementos
    let args2 = Element::List(vec![
        make_element("SPOP"),
        make_element("pop_set"),
        Element::Integer(2),
    ]);
    let res2 = handle_spop(&args2, infra.clone(), logger_sender.clone(), 20);
    if let Element::List(v) = res2 {
        assert_eq!(v.len(), 2);
    }
}
