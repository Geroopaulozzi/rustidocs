//! Módulo de almacenamiento en memoria.
//!
//! Este componente actúa como la base de datos en memoria del servidor,
//! permitiendo almacenar y recuperar claves Redis (strings, listas, sets, etc.).
//! Es utilizado internamente por los handlers de comandos.

use common::element::Element;
use std::collections::HashMap;

/// Representa el almacén principal de claves y valores del servidor.
///
/// Cada valor puede ser un string, lista, entero, set, etc., representado por un `Element`.
/// Similar al almacenamiento en memoria de Redis.
pub struct Infrastructure {
    /// Diccionario clave → valor (elementos RESP).
    dict: HashMap<String, Element>,
}

impl Infrastructure {
    /// Crea un almacén vacío.
    ///
    /// # Retorna
    /// Una nueva instancia de `Infrastructure`.
    pub fn new() -> Infrastructure {
        Infrastructure {
            dict: HashMap::new(),
        }
    }

    /// Inserta o reemplaza el valor para una clave.
    ///
    /// # Argumentos
    /// - `key`: Clave tipo string.
    /// - `value`: Valor como `Element`.
    pub fn insert(&mut self, key: String, value: Element) {
        self.dict.insert(key, value);
    }

    /// Obtiene una referencia al valor asociado a una clave, si existe.
    ///
    /// # Argumentos
    /// - `key`: Clave a consultar.
    ///
    /// # Retorna
    /// `Some(&Element)` si la clave existe, o `None` si no.
    pub fn get(&self, key: &str) -> Option<&Element> {
        self.dict.get(key)
    }

    /// Elimina una clave del diccionario.
    ///
    /// # Retorna
    /// `true` si la clave existía y fue eliminada, `false` en caso contrario.
    pub fn del(&mut self, key: &str) -> bool {
        self.dict.remove(key).is_some()
    }

    /// Inserta elementos al principio de una lista existente o crea una nueva lista.
    ///
    /// Equivalente a `LPUSH` en Redis.
    ///
    /// # Argumentos
    /// - `key`: Clave de la lista.
    /// - `values`: Lista de elementos a insertar al inicio.
    ///
    /// # Retorna
    /// Nueva longitud de la lista.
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

    /// Elimina y devuelve el primer elemento de la lista (si existe).
    ///
    /// Equivalente a `LPOP` en Redis.
    ///
    /// # Retorna
    /// - `Some(Element)` si la lista tenía elementos.
    /// - `None` si no existe o está vacía.
    pub fn lpop(&mut self, key: &str) -> Option<Element> {
        if let Some(Element::List(v)) = self.dict.get_mut(key) {
            if !v.is_empty() {
                return Some(v.remove(0));
            }
        }
        None
    }

    /// Devuelve una porción de la lista entre los índices `start` y `stop` (ambos inclusive).
    ///
    /// Soporta índices negativos como en Redis (`-1` = último).
    ///
    /// # Retorna
    /// Un vector de elementos clonados dentro del rango.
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
