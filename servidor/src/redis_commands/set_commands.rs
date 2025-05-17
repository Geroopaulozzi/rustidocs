use std::collections::HashSet;
use std::sync::{Arc, Mutex, RwLock};
use common::element::Element;
use crate::infrastructure::Infrastructure;

/// SADD key member
/// Agrega miembroal conjunto. Devuelve Integer(cantidad de elementos agregados).
pub fn handle_sadd(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() >= 3 { v } else {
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
            )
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
        if v.len() >= 3 { v } else {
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
                )
            }
        }
    }
    Element::Integer(removed)
}

/// SMEMBERS key
/// Devuelve Element::Set(contenido) o Set vacío si no existe.
pub fn handle_smembers(args: &Element, infra: Arc<RwLock<Infrastructure>>) -> Element {
    let items = if let Element::List(v) = args {
        if v.len() == 2 { v } else {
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
    let mut database = infra.read().unwrap();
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
        if v.len() == 3 { v } else {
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
        if v.len() == 2 { v } else {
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
    let mut database = infra.read().unwrap();
    match database.get(key) {
        Some(Element::Set(set)) => Element::Integer(set.len() as i32),
        Some(_) => Element::ErrorType(
            "WRONGTYPE Operation against a key holding the wrong kind of value".into(),
        ),
        None => Element::Integer(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use common::element::Element;
    use crate::infrastructure::Infrastructure;
    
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
        let mut infra = Arc::new(RwLock::new(Infrastructure::new()));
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
}
