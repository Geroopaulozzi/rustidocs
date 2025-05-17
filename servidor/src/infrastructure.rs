use common::element::Element;
use std::collections::HashMap;

/// Almacén en memoria que soporta strings, lists, sets, etc.
pub struct Infrastructure {
    dict: HashMap<String, Element>,
}

impl Infrastructure {
    /// Crea un almacén vacío.
    pub fn new() -> Infrastructure {
        Infrastructure {
            dict: HashMap::new(),
        }
    }

    /// Inserta o reemplaza el valor para la clave dada.
    pub fn insert(&mut self, key: String, value: Element) {
        self.dict.insert(key, value);
    }

    /// Obtiene una referencia al valor asociado, si existe.
    pub fn get(&self, key: &str) -> Option<&Element> {
        self.dict.get(key)
    }

    /// Elimina la clave, devolviendo `true` si existía.
    pub fn del(&mut self, key: &str) -> bool {
        self.dict.remove(key).is_some()
    }

    /// LPUSH: inserta cada elemento de `values` al frente de la lista en `key`.
    /// Devuelve la nueva longitud de la lista.
    pub fn lpush(&mut self, key: &str, values: &[Element]) -> usize {
        let list = match self.dict.get_mut(key) {
            Some(Element::List(v)) => v,
            _ => {
                self.dict.insert(key.to_string(), Element::List(Vec::new()));
                match self.dict.get_mut(key).unwrap() {
                    Element::List(v) => v,
                    _ => unreachable!(),
                }
            }
        };
        for val in values {
            list.insert(0, val.clone());
        }
        list.len()
    }

    /// LPOP: saca y devuelve el primer elemento de la lista en `key`,
    /// o `None` si no existe o está vacía.
    pub fn lpop(&mut self, key: &str) -> Option<Element> {
        if let Some(Element::List(v)) = self.dict.get_mut(key) {
            if !v.is_empty() {
                return Some(v.remove(0));
            }
        }
        None
    }

    /// LRANGE: devuelve los elementos desde `start` hasta `stop` (inclusive).
    /// En Redis, `start=0, stop=-1` significa “toda la lista”.
    pub fn lrange(&self, key: &str, start: isize, stop: isize) -> Vec<Element> {
        if let Some(Element::List(v)) = self.dict.get(key) {
            let len = v.len() as isize;
            let s = if start < 0 { len + start } else { start }.max(0);
            let e = if stop < 0 { len + stop } else { stop }.min(len - 1);
            if s <= e {
                return v
                    .iter()
                    .skip(s as usize)
                    .take((e - s + 1) as usize)
                    .cloned()
                    .collect();
            }
        }
        Vec::new()
    }
}

impl Default for Infrastructure {
    fn default() -> Self {
        Self::new()
    }
}
