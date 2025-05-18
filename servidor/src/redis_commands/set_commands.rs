use crate::infrastructure::Infrastructure;
use common::element::Element;
use rand::prelude::*;
use rand::seq::IteratorRandom;
use std::collections::HashSet;
use std::sync::{Arc, RwLock};

/// SADD key member
/// Agrega miembro al conjunto. Devuelve Integer(cantidad de elementos agregados).
pub fn handle_sadd(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() >= 3 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SADD".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SADD command".into());
    };
    let key = if let Element::RedisString(k) = &items[1] {
        k.clone()
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let mut database = infra.write().unwrap();
    let mut set = match database.get(&key) {
        Some(Element::Set(existing)) => existing.clone(),
        Some(_) => {
            return Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            );
        }
        None => HashSet::new(),
    };
    let mut added = 0;
    for member in &items[2..] {
        if set.insert(member.clone()) {
            added += 1;
        }
    }
    database.insert(key, Element::Set(set));
    Element::Integer(added)
}

/// SREM key member
/// Elimina miembro del conjunto. Devuelve Integer(cantidad de elementos eliminados).
pub fn handle_srem(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() >= 3 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SREM".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SREM command".into());
    };
    let key = if let Element::RedisString(k) = &items[1] {
        k.clone()
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let mut removed = 0;
    let mut database = infra.write().unwrap();
    if let Some(existing) = database.get(&key) {
        match existing {
            Element::Set(old_set) => {
                let mut set = old_set.clone();
                for member in &items[2..] {
                    if set.remove(member) {
                        removed += 1;
                    }
                }
                database.insert(key, Element::Set(set));
            }
            _ => {
                return Element::ErrorType(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
                );
            }
        }
    }
    Element::Integer(removed)
}

/// SMEMBERS key
/// Devuelve Element::Set(contenido) o Set vacío si no existe.
pub fn handle_smembers(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() == 2 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SMEMBERS".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SMEMBERS command".into());
    };
    let key = if let Element::RedisString(k) = &items[1] {
        k
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let database = infra.read().unwrap();
    match database.get(key) {
        Some(Element::Set(set)) => Element::Set(set.clone()),
        Some(_) => Element::ErrorType(
            "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
        ),
        None => Element::Set(HashSet::new()),
    }
}

/// SISMEMBER key member
/// Devuelve 1 si pertenece, 0 si no o si no existe la clave.
pub fn handle_sismember(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() == 3 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SISMEMBER".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SISMEMBER command".into());
    };
    let key = if let Element::RedisString(k) = &items[1] {
        k
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let member = &items[2];
    let database = infra.read().unwrap();
    match database.get(key) {
        Some(Element::Set(set)) => {
            if set.contains(member) {
                Element::Integer(1)
            } else {
                Element::Integer(0)
            }
        }
        Some(_) => Element::ErrorType(
            "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
        ),
        None => Element::Integer(0),
    }
}

/// SCARD key
/// Devuelve cantidad de miembros o 0 si no existe.
pub fn handle_scard(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() == 2 {
            v
        } else {
            return Element::ErrorType("ERR wrong number of args for SCARD".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SCARD command".into());
    };
    let key = if let Element::RedisString(k) = &items[1] {
        k
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let database = infra.read().unwrap();
    match database.get(key) {
        Some(Element::Set(set)) => Element::Integer(set.len() as i32),
        Some(_) => Element::ErrorType(
            "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
        ),
        None => Element::Integer(0),
    }
}

/// SUNION key [key ...]
/// Unión de uno o más conjuntos.
pub fn handle_sunion(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() >= 2 {
            &v[1..]
        } else {
            return Element::ErrorType("ERR wrong number of args for SUNION".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SUNION command".into());
    };
    let mut result = HashSet::new();
    let db = infra.read().unwrap();
    for key_el in items {
        if let Element::RedisString(key) = key_el {
            if let Some(Element::Set(set)) = db.get(key) {
                for member in set {
                    result.insert(member.clone());
                }
            }
        } else {
            return Element::ErrorType("ERR key must be a string".into());
        }
    }
    Element::Set(result)
}

/// SINTER key [key ...]
/// Intersección de uno o más conjuntos.
pub fn handle_sinter(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() >= 2 {
            &v[1..]
        } else {
            return Element::ErrorType("ERR wrong number of args for SINTER".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SINTER command".into());
    };
    let mut iter = items.iter();
    let db = infra.read().unwrap();
    let first = if let Some(Element::RedisString(k)) = iter.next() {
        match db.get(k) {
            Some(Element::Set(set)) => set.clone(),
            Some(_) => return Element::ErrorType("WRONGTYPE".into()),
            None => HashSet::new(),
        }
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let result = iter.fold(first, |acc, key_el| {
        if let Element::RedisString(k) = key_el {
            if let Some(Element::Set(set)) = db.get(k) {
                acc.intersection(set).cloned().collect()
            } else {
                HashSet::new()
            }
        } else {
            HashSet::new()
        }
    });
    Element::Set(result)
}

/// SDIFF key [key ...]
/// Diferencia de conjuntos: elementos de key1 que no están en los demás.
pub fn handle_sdiff(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() >= 2 {
            &v[1..]
        } else {
            return Element::ErrorType("ERR wrong number of args for SDIFF".into());
        }
    } else {
        return Element::ErrorType("ERR malformed SDIFF command".into());
    };
    let mut iter = items.iter();
    let database = infra.read().unwrap();
    let first = if let Some(Element::RedisString(k)) = iter.next() {
        match database.get(k) {
            Some(Element::Set(set)) => set.clone(),
            Some(_) => return Element::ErrorType("WRONGTYPE".into()),
            None => HashSet::new(),
        }
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let result = iter.fold(first, |acc, key_el| {
        if let Element::RedisString(k) = key_el {
            if let Some(Element::Set(set)) = database.get(k) {
                acc.difference(set).cloned().collect()
            } else {
                acc
            }
        } else {
            acc
        }
    });
    Element::Set(result)
}

/// SPOP key /[count/]
/// Extrae y elimina uno o más miembros al azar de un conjunto.
pub fn handle_spop(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let v = if let Element::List(v) = args {
        v
    } else {
        return Element::ErrorType("ERR malformed SPOP command".into());
    };
    if v.len() < 2 || v.len() > 3 {
        return Element::ErrorType("ERR wrong number of args for SPOP".into());
    }
    let key = if let Element::RedisString(k) = &v[1] {
        k.clone()
    } else {
        return Element::ErrorType("ERR key must be a string".into());
    };
    let count = if v.len() == 2 {
        1
    } else {
        match &v[2] {
            Element::Integer(n) if *n > 0 => *n as usize,
            Element::Integer(_) => 0,
            _ => return Element::ErrorType("ERR count must be an integer".into()),
        }
    };
    let mut database = infra.write().unwrap();
    let mut set = match database.get(&key) {
        Some(Element::Set(s)) if !s.is_empty() => s.clone(),
        Some(Element::Set(_)) | None => return Element::Set(HashSet::new()),
        Some(_) => {
            return Element::ErrorType(
                "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
            );
        }
    };
    let mut rng = thread_rng();
    let mut removed = Vec::new();
    for _ in 0..count {
        if let Some(elem) = set.iter().cloned().choose(&mut rng) {
            set.remove(&elem);
            removed.push(elem);
        } else {
            break;
        }
    }
    if set.is_empty() {
        database.del(&key);
    } else {
        database.insert(key.clone(), Element::Set(set));
    }
    match removed.len() {
        0 => Element::Set(HashSet::new()),
        1 => removed.into_iter().next().unwrap(),
        _ => Element::List(removed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::Infrastructure;
    use common::element::Element;
    use std::collections::HashSet;

    fn make_element(s: &str) -> Element {
        Element::RedisString(s.to_string())
    }

    #[test]
    fn test_sadd_new_key() {
        let infra: Arc<RwLock<Infrastructure>> = Arc::new(RwLock::new(Infrastructure::new()));
        let args = Element::List(vec![
            make_element("SADD"),
            make_element("frutas"),
            make_element("manzana"),
            make_element("pera"),
            make_element("manzana"),
        ]);
        let res = handle_sadd(&args, infra.clone());
        assert_eq!(res, Element::Integer(2));
        let database = infra.write().unwrap();
        if let Some(Element::Set(set)) = database.get("frutas") {
            let mut expected = HashSet::new();
            expected.insert(make_element("manzana"));
            expected.insert(make_element("pera"));
            assert_eq!(set, &expected);
        } else {
            panic!("La clave 'frutas' no existe como Set");
        }
    }

    #[test]
    fn test_sadd_wrong_type() {
        let infra: Arc<RwLock<Infrastructure>> = Arc::new(RwLock::new(Infrastructure::new()));
        {
            let mut database = infra.write().unwrap();
            database.insert("x".into(), Element::RedisString("hola".into()));
        }
        let args = Element::List(vec![
            make_element("SADD"),
            make_element("x"),
            make_element("a"),
        ]);
        let res = handle_sadd(&args, infra.clone());
        assert!(matches!(res, Element::ErrorType(_)));
    }

    #[test]
    fn test_srem_elements() {
        let infra: Arc<RwLock<Infrastructure>> = Arc::new(RwLock::new(Infrastructure::new()));
        let mut initial = HashSet::new();
        initial.insert(make_element("a"));
        initial.insert(make_element("b"));
        initial.insert(make_element("c"));
        {
            let mut database = infra.write().unwrap();
            database.insert("mi_set".into(), Element::Set(initial));
        }
        let args = Element::List(vec![
            make_element("SREM"),
            make_element("mi_set"),
            make_element("b"),
            make_element("d"),
        ]);
        let res = handle_srem(&args, infra.clone());
        assert_eq!(res, Element::Integer(1));
        let database = infra.write().unwrap();
        if let Some(Element::Set(set)) = database.get("mi_set") {
            let mut expected = HashSet::new();
            expected.insert(make_element("a"));
            expected.insert(make_element("c"));
            assert_eq!(set, &expected);
        } else {
            panic!("mi_set no es un Set");
        }
    }

    #[test]
    fn test_srem_nonexistent_key() {
        let infra: Arc<RwLock<Infrastructure>> = Arc::new(RwLock::new(Infrastructure::new()));
        let args = Element::List(vec![
            make_element("SREM"),
            make_element("no_existe"),
            make_element("x"),
        ]);
        let res = handle_srem(&args, infra);
        assert_eq!(res, Element::Integer(0));
    }

    #[test]
    fn test_smembers_and_scard() {
        let infra: Arc<RwLock<Infrastructure>> = Arc::new(RwLock::new(Infrastructure::new()));
        let args_sm = Element::List(vec![make_element("SMEMBERS"), make_element("vacio")]);
        let res_sm = handle_smembers(&args_sm, infra.clone());
        assert_eq!(res_sm, Element::Set(HashSet::new()));
        let args_sc = Element::List(vec![make_element("SCARD"), make_element("vacio")]);
        let res_sc = handle_scard(&args_sc, infra.clone());
        assert_eq!(res_sc, Element::Integer(0));

        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("vacio"),
                make_element("x"),
                make_element("y"),
            ]),
            infra.clone(),
        );
        let res_sm2 = handle_smembers(&args_sm, infra.clone());
        if let Element::Set(set) = res_sm2 {
            let mut expected = HashSet::new();
            expected.insert(make_element("x"));
            expected.insert(make_element("y"));
            assert_eq!(set, expected);
        } else {
            panic!("SMEMBERS no devolvió Set");
        }
        let res_sc2 = handle_scard(&args_sc, infra.clone());
        assert_eq!(res_sc2, Element::Integer(2));
    }

    #[test]
    fn test_sismember() {
        let infra = Arc::new(RwLock::new(Infrastructure::new()));
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("sorteo"),
                make_element("rojo"),
            ]),
            infra.clone(),
        );
        let yes = Element::List(vec![
            make_element("SISMEMBER"),
            make_element("sorteo"),
            make_element("rojo"),
        ]);
        assert_eq!(handle_sismember(&yes, infra.clone()), Element::Integer(1));
        let no = Element::List(vec![
            make_element("SISMEMBER"),
            make_element("sorteo"),
            make_element("azul"),
        ]);
        assert_eq!(handle_sismember(&no, infra.clone()), Element::Integer(0));
    }

    #[test]
    fn test_sunion_multiple_sets() {
        let infra = Arc::new(RwLock::new(Infrastructure::new()));

        // Conjuntos: a={1,2}, b={2,3}, c no existe
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("a"),
                make_element("1"),
                make_element("2"),
            ]),
            infra.clone(),
        );
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("b"),
                make_element("2"),
                make_element("3"),
            ]),
            infra.clone(),
        );

        let args = Element::List(vec![
            make_element("SUNION"),
            make_element("a"),
            make_element("b"),
            make_element("c"),
        ]);
        let res = handle_sunion(&args, infra.clone());
        if let Element::Set(set) = res {
            let mut exp = HashSet::new();
            exp.insert(make_element("1"));
            exp.insert(make_element("2"));
            exp.insert(make_element("3"));
            assert_eq!(set, exp);
        } else {
            panic!("Expected Set for SUNION");
        }
    }

    #[test]
    fn test_sinter_with_empty_and_missing() {
        let infra = Arc::new(RwLock::new(Infrastructure::new()));
        // a={x,y}, b={y,z}, c empty
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("a"),
                make_element("x"),
                make_element("y"),
            ]),
            infra.clone(),
        );
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("b"),
                make_element("y"),
                make_element("z"),
            ]),
            infra.clone(),
        );
        {

            let mut database = infra.write().unwrap();
            database.insert("c".into(), Element::Set(HashSet::new()));
        }

        let args = Element::List(vec![
            make_element("SINTER"),
            make_element("a"),
            make_element("b"),
            make_element("c"),
        ]);
        let res = handle_sinter(&args, infra.clone());
        if let Element::Set(set) = res {
            // intersección de a∩b∩c = ∅
            assert!(set.is_empty());
        } else {
            panic!("Expected Set for SINTER");
        }
    }

    #[test]
    fn test_sdiff_various() {
        let infra = Arc::new(RwLock::new(Infrastructure::new()));
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("x"),
                make_element("a"),
                make_element("b"),
                make_element("c"),
            ]),
            infra.clone(),
        );
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("y"),
                make_element("b"),
            ]),
            infra.clone(),
        );
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("z"),
                make_element("c"),
                make_element("d"),
            ]),
            infra.clone(),
        );

        // x - y - z = {a}
        let args = Element::List(vec![
            make_element("SDIFF"),
            make_element("x"),
            make_element("y"),
            make_element("z"),
        ]);
        let res = handle_sdiff(&args, infra.clone());
        if let Element::Set(set) = res {
            let mut exp = HashSet::new();
            exp.insert(make_element("a"));
            assert_eq!(set, exp);
        } else {
            panic!("Expected Set for SDIFF");
        }
    }

    #[test]
    fn test_spop_single_and_removal() {
        let db = Arc::new(RwLock::new(Infrastructure::new()));
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("s"),
                make_element("only"),
            ]),
            db.clone(),
        );

        // Extrae único miembro
        let args1 = Element::List(vec![make_element("SPOP"), make_element("s")]);
        let res1 = handle_spop(&args1, db.clone());
        assert_eq!(res1, make_element("only"));
        // Ahora la clave debe no existir o estar vacía
        let infra = db.write().unwrap();
        assert!(
            infra
                .get("s")
                .is_none_or(|e| matches!(e, Element::Set(set) if set.is_empty()))
        );
    }

    #[test]
    fn test_spop_with_count_and_state() {
        let infra = Arc::new(RwLock::new(Infrastructure::new()));
        let _ = handle_sadd(
            &Element::List(vec![
                make_element("SADD"),
                make_element("s"),
                make_element("a"),
                make_element("b"),
                make_element("c"),
            ]),
            infra.clone(),
        );

        // Pide 2 miembros aleatorios
        let args2 = Element::List(vec![
            make_element("SPOP"),
            make_element("s"),
            Element::Integer(2),
        ]);
        let res2 = handle_spop(&args2, infra.clone());
        if let Element::List(v) = res2 {
            // Deben ser 2 distintos
            assert_eq!(v.len(), 2);
            // Queda un miembro
            let database = infra.read().unwrap();
            if let Some(Element::Set(set)) = database.get("s") {
                assert_eq!(set.len(), 1);
                // Ninguno de los devueltos debe estar ya en el set
                for elt in v {
                    assert!(!set.contains(&elt));
                }
            } else {
                panic!("Expected Set for remaining");
            }
        } else {
            panic!("Expected List for SPOP count");
        }
    }

    #[test]
    fn test_spop_empty_and_nonexistent() {
        let infra = Arc::new(RwLock::new(Infrastructure::new()));
        // inexistente
        let args1 = Element::List(vec![make_element("SPOP"), make_element("nx")]);
        let res1 = handle_spop(&args1, infra.clone());
        assert_eq!(res1, Element::Set(HashSet::new()));
        // vacío
        {

            let mut database = infra.write().unwrap();
            database.insert("e".into(), Element::Set(HashSet::new()));
        }
        let args2 = Element::List(vec![make_element("SPOP"), make_element("e")]);
        let res2 = handle_spop(&args2, infra.clone());
        assert_eq!(res2, Element::Set(HashSet::new()));
    }
}
