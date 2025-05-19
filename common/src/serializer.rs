//! Módulo de serialización de `Element` al formato RESP.
//!
//! Transforma estructuras `Element` internas en strings RESP válidos,
//! compatibles con clientes Redis estándar.

use crate::element::Element;

/// Convierte un `Element` en su representación como string RESP.
///
/// # Ejemplos
/// - `Element::Integer(42)` → `":42\r\n"`
/// - `Element::RedisString("OK")` → `"+OK\r\n"`
/// - `Element::List([...])` → `*<n>\r\n<elem1>...\r\n`
///
/// # Argumentos
/// - `element`: referencia al `Element` a serializar.
///
/// # Retorna
/// - Un `String` RESP bien formado.
pub fn serialize_element(element: &Element) -> String {
    match element {
        Element::RedisString(s) => format!("+{}\r\n", s),
        Element::Integer(i) => format!(":{}\r\n", i),
        Element::ErrorType(e) => format!("-{}\r\n", e),
        Element::Binary(b) => format!("${}\r\n{}\r\n", b.len(), String::from_utf8_lossy(b)),
        Element::List(elems) => {
            let mut out = format!("*{}\r\n", elems.len());
            for el in elems {
                out.push_str(&serialize_element(el));
            }
            out
        }
        Element::Set(set) => {
            let mut elems: Vec<&Element> = set.iter().collect();
            elems.sort_by_key(|a| serialize_element(a));
            let mut out = format!("*{}\r\n", elems.len());
            for el in elems {
                out.push_str(&serialize_element(el));
            }
            out
        }
    }
}
