//! Módulo de almacenamiento en memoria.
//!
//! Este componente actúa como la base de datos en memoria del servidor,
//! permitiendo almacenar y recuperar claves Redis (strings, listas, sets, etc.).
//! Es utilizado internamente por los handlers de comandos.

use common::element::Element;
use common::errors::Error::{CouldntReadFile, CouldntWriteFile, StringCouldntBeParsed};
use common::errors::*;
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};

use crate::cluster::redis_cluster::calcular_slot;

/// Representa el almacén principal de claves y valores del servidor.
///
/// Cada valor puede ser un string, lista, entero, set, etc., representado por un `Element`.
/// Similar al almacenamiento en memoria de Redis.
#[derive(Debug, Clone, PartialEq, Eq)]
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

    pub fn dump(&self, file: &mut File) -> Result<(), Error> {
        let length = self.dict.len() as u32;
        file.write(&length.to_le_bytes())
            .map_err(|_| CouldntWriteFile)?;
        for (key, value) in &self.dict {
            let key_length = (key.len() as u32).to_le_bytes();
            file.write(&key_length).map_err(|_| CouldntWriteFile)?;
            file.write(key.as_bytes()).map_err(|_| CouldntWriteFile)?;
            value.dump(file).map_err(|_| CouldntWriteFile)?;
        }
        Ok(())
    }

    pub fn load(file: &mut File) -> Result<Infrastructure, common::errors::Error> {
        let mut dict = HashMap::new();
        let mut length_buffer = [0u8; 4];
        file.read_exact(&mut length_buffer)
            .map_err(|_| CouldntReadFile)?;
        let length = u32::from_le_bytes(length_buffer);
        for _ in 0..length {
            let mut length_buffer = [0u8; 4];
            file.read_exact(&mut length_buffer)
                .map_err(|_| CouldntReadFile)?;
            let key_length = u32::from_le_bytes(length_buffer);
            let mut key_buffer = vec![0u8; key_length as usize];
            file.read_exact(&mut key_buffer)
                .map_err(|_| CouldntReadFile)?;
            let key = String::from_utf8(key_buffer).map_err(|_| StringCouldntBeParsed)?;
            let value = Element::load(file)?;
            dict.insert(key, value);
        }
        Ok(Infrastructure { dict })
    }

    /// Nuevas para cluster
    pub fn slot_esta_ocupado(&self, slot: u16) -> bool {
        self.dict.keys().any(|k| calcular_slot(k) == slot)
    }

    pub fn claves_por_slot(&self, slot: u16) -> Vec<String> {
        self.dict
            .keys()
            .filter(|k| calcular_slot(k) == slot)
            .cloned()
            .collect()
    }

}

impl Default for Infrastructure {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::element::Element::RedisString;
    #[test]
    fn dump_read_infraestructure_varied() {
        let mut file = File::create("/tmp/dump_read_infraestructure_varied").unwrap();
        let mut readable_file = File::open("/tmp/dump_read_infraestructure_varied").unwrap();
        let string = Element::RedisString("hello".to_string());
        let integer = Element::Integer(1);
        let integers = Element::List(vec![
            Element::Integer(32i32),
            Element::Integer(64i32),
            Element::Integer(128i32),
        ]);
        let strings = Element::List(vec![
            RedisString("hola1".to_string()),
            RedisString("hola2".to_string()),
            RedisString("hola3".to_string()),
        ]);
        let mut infrastructure = Infrastructure::new();
        infrastructure.insert(String::from("hello"), string);
        infrastructure.insert("integer".to_string(), integer);
        infrastructure.insert(String::from("integers"), integers);
        infrastructure.insert(String::from("strings"), strings);
        infrastructure.dump(&mut file).unwrap();

        let loaded_infraestructure = Infrastructure::load(&mut readable_file).unwrap();
        assert_eq!(loaded_infraestructure, infrastructure);
    }
}
