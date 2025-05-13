use std::collections::HashMap;
use std::io::{Read, Write};
use byteorder::{WriteBytesExt, ReadBytesExt, LittleEndian};
use common::element::Element;
use common::errors::*;
use common::errors::Error::{CouldntReadFile, CouldntWriteFile, StringCouldntBeParsed};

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
            let e = if stop  < 0 { len + stop  } else { stop  }.min(len - 1);
            if s <= e {
                return v.iter()
                    .skip(s as usize)
                    .take((e - s + 1) as usize)
                    .cloned()
                    .collect();
            }
        }
        Vec::new()
    }

    pub fn dump<W: Write>(&self, mut writer: W) -> Result<(),Error> {
        writer.write_u32::<LittleEndian>(self.dict.len() as u32).map_err(|_| CouldntWriteFile)?;

        for(key,value) in &self.dict {
            writer.write_u32::<LittleEndian>(key.len() as u32).map_err(|_| CouldntWriteFile)?;
            writer.write_all(key.as_bytes()).map_err(|_| CouldntWriteFile)?;
            value.dump(&mut writer).map_err(|_| CouldntWriteFile)?;
        }
        Ok(())
    }

    pub fn load<R: Read>(mut reader: R) -> Result<Infrastructure,common::errors::Error> {
        let mut dict = HashMap::new();
        let len = match reader.read_u32::<LittleEndian>() {
            Ok(len) => len as usize,
            Err(_) => return Err(CouldntReadFile),
        };
        for _ in 0..len {
            let key_len = match reader.read_u32::<LittleEndian>() {
                Ok(len) => len as usize,
                Err(_) => return Err(CouldntReadFile),
            };
            let mut key_buffer = vec![0u8; key_len];
            reader.read_exact(&mut key_buffer).map_err(|_| CouldntReadFile)?;
            let key = String::from_utf8(key_buffer).map_err(|_| StringCouldntBeParsed)?;
            let value = Element::load(&mut reader)?;
            dict.insert(key, value);
        }
        Ok(Infrastructure { dict })
    }
}

impl Default for Infrastructure {
    fn default() -> Self {
        Self::new()
    }
}
