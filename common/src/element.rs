//! Representación interna de los elementos RESP (Redis Serialization Protocol).
//!
//! Esta enum `Element` es la estructura común que usan el parser, los handlers
//! y los serializadores para manipular datos como strings, enteros, listas, sets y errores.

use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::hash::{Hash, Hasher};

/// Enum que representa un valor RESP.
///
/// Los valores soportan strings, enteros, errores, listas, sets y binarios.
///
/// Se usa internamente para interpretar y manipular los datos RESP
/// tanto desde los clientes como entre nodos en el cluster.
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Element {
    /// String textual (`+OK\r\n` o `$5\r\nhello\r\n`)
    RedisString(String),
    /// Entero (`:42\r\n`)
    Integer(i32),
    /// Mensaje de error (`-ERR something went wrong\r\n`)
    ErrorType(String),
    /// Lista de elementos (`*3\r\n:1\r\n:2\r\n:3\r\n`)
    List(Vec<Element>),
    /// Conjunto de elementos únicos (sin orden garantizado)
    Set(HashSet<Element>),
    /// Datos binarios (`$N\r\n...`)
    Binary(Vec<u8>),
}

impl fmt::Display for Element {
    /// Convierte el `Element` en una representación de texto.
    ///
    /// Esta función se usa para depuración o impresión legible al usuario.
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Element::RedisString(s) => write!(f, "{}", s),
            Element::Integer(i) => write!(f, "{}", i),
            Element::ErrorType(s) => write!(f, "-{}", s),
            Element::List(list) => {
                let elements: Vec<String> =
                    list.iter().map(|element| element.to_string()).collect();
                write!(f, "[{}]", elements.join(", "))
            }
            Element::Set(set) => write!(f, "{:?}", set),
            Element::Binary(b) => write!(f, "{:?}", b),
        }
    }
}

impl Hash for Element {
    /// Implementación de hash personalizada para `Element`.
    ///
    /// Es importante para poder usar `Element` en `HashSet`, especialmente
    /// para `Set`, donde el orden no importa pero el contenido sí.
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Element::RedisString(s) => {
                state.write_u8(0);
                s.hash(state);
            }
            Element::Integer(i) => {
                state.write_u8(1);
                i.hash(state);
            }
            Element::ErrorType(e) => {
                state.write_u8(2);
                e.hash(state);
            }
            Element::List(v) => {
                state.write_u8(3);
                v.hash(state);
            }
            Element::Set(set) => {
                state.write_u8(4);
                let mut hashes: Vec<u64> = set
                    .iter()
                    .map(|e| {
                        let mut h = DefaultHasher::new();
                        e.hash(&mut h);
                        h.finish()
                    })
                    .collect();
                hashes.sort_unstable();
                for h in hashes {
                    state.write(&h.to_ne_bytes());
                }
            }
            Element::Binary(b) => {
                state.write_u8(5);
                b.hash(state);
            }
        }
    }
}
