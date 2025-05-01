use std::collections::HashMap;
use common::element::Element;

pub struct Infrastructure {
    dict: HashMap<String, Element>,
}

impl Infrastructure {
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
}
