//! Parser RESP → Element.
//!
//! Este módulo implementa un parser para el protocolo RESP (Redis Serialization Protocol).
//! Convierte datos en crudo recibidos por TCP en estructuras `Element` para su procesamiento
//! dentro del servidor.

use crate::element::Element;
use std::io::{self, ErrorKind};
use std::str;

/// Intenta parsear un elemento RESP completo desde el buffer.
///
/// Se analiza el primer byte para identificar el tipo de dato RESP:
/// - `'+'` → String simple
/// - `'-'` → Error
/// - `':'` → Entero
/// - `'$'` → String bulk
/// - `'*'` → Array
///
/// # Retorna
/// - `Ok(Some(Element))` si se parseó un elemento completo.
/// - `Ok(None)` si no hay suficientes bytes (caso común por fragmentación TCP).
/// - `Err` si el formato es inválido.
pub fn parse_element(buf: &mut Vec<u8>) -> io::Result<Option<Element>> {
    if buf.is_empty() {
        return Ok(None);
    }
    match buf[0] {
        b'+' => parse_simple(buf).map(|opt| opt.map(Element::RedisString)),
        b'-' => parse_simple(buf).map(|opt| opt.map(Element::ErrorType)),
        b':' => parse_integer(buf).map(|opt| opt.map(|i| Element::Integer(i as i32))),
        b'$' => parse_bulk(buf),
        b'*' => parse_array(buf),
        _ => Err(io::Error::new(
            ErrorKind::InvalidData,
            "Tipo RESP desconocido",
        )),
    }
}

/// Parsea un string simple (`+...`) o error (`-...`) hasta `\r\n`.
fn parse_simple(buf: &mut Vec<u8>) -> io::Result<Option<String>> {
    if let Some(pos) = find_crlf(buf) {
        let line = buf.drain(..pos + 2).collect::<Vec<u8>>();
        let content = &line[1..pos];
        let s = str::from_utf8(content)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "UTF-8 inválido"))?
            .to_string();
        Ok(Some(s))
    } else {
        Ok(None)
    }
}

/// Parsea un entero RESP (`:123\r\n`).
fn parse_integer(buf: &mut Vec<u8>) -> io::Result<Option<i64>> {
    if let Some(pos) = find_crlf(buf) {
        let line = buf.drain(..pos + 2).collect::<Vec<u8>>();
        let num = str::from_utf8(&line[1..pos])
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "UTF-8 inválido"))?
            .parse::<i64>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Entero inválido"))?;
        Ok(Some(num))
    } else {
        Ok(None)
    }
}

/// Parsea un string bulk (`$<len>\r\n<data>\r\n`) como `RedisString` o `Binary`.
///
/// Si el string no es UTF-8 válido, se interpreta como binario.
fn parse_bulk(buf: &mut Vec<u8>) -> io::Result<Option<Element>> {
    if let Some(pos) = find_crlf(buf) {
        let header = buf.drain(..pos + 2).collect::<Vec<u8>>();
        let len = str::from_utf8(&header[1..pos])
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "UTF-8 inválido"))?
            .parse::<isize>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Longitud inválida"))?;
        if len < 0 {
            return Ok(Some(Element::Binary(Vec::new())));
        }
        let total = (len as usize) + 2;
        if buf.len() < total {
            buf.splice(..0, header);
            return Ok(None);
        }
        let data = buf.drain(..len as usize).collect::<Vec<u8>>();
        buf.drain(..2); // eliminar \r\n
        match String::from_utf8(data.clone()) {
            Ok(s) => Ok(Some(Element::RedisString(s))),
            Err(_) => Ok(Some(Element::Binary(data))),
        }
    } else {
        Ok(None)
    }
}

/// Parsea un arreglo RESP (`*<n>\r\n<elem1><elem2>...`) de elementos.
///
/// Llama recursivamente a `parse_element` para parsear los elementos del array.
/// Si no hay suficientes bytes para completar el array, se restaura el encabezado.
fn parse_array(buf: &mut Vec<u8>) -> io::Result<Option<Element>> {
    if let Some(pos) = find_crlf(buf) {
        let header = buf.drain(..pos + 2).collect::<Vec<u8>>();
        let count = str::from_utf8(&header[1..pos])
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "UTF-8 inválido"))?
            .parse::<isize>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Conteo inválido"))?;
        if count < 0 {
            return Ok(Some(Element::List(Vec::new())));
        }
        let mut items = Vec::with_capacity(count as usize);
        for _ in 0..count {
            match parse_element(buf)? {
                Some(elem) => items.push(elem),
                None => {
                    buf.splice(..0, header.clone().into_iter());
                    return Ok(None);
                }
            }
        }
        Ok(Some(Element::List(items)))
    } else {
        Ok(None)
    }
}

// Busca la primera ocurrencia de "\r\n" y devuelve el índice del `\r`.

// Usado para determinar el final de encabezados RESP.
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

// Parsea una línea de texto de entrada en un `Element::List`.

// Interpreta comandos como:
// - `PUBLISH canal mensaje` (permite espacios en el mensaje),
// - otros comandos (como `SET key value`, `GET key`, etc.).

// # Ejemplos
// ```
// let el = parse_input_to_element("SET foo 123");
// assert!(matches!(el, Element::List(_)));
// ```
pub fn parse_input_to_element(input: &str) -> Element {
    if input.to_uppercase().starts_with("PUBLISH ") {
        let mut parts = input.splitn(3, ' ');
        let cmd = parts.next().unwrap_or("").to_string();
        let chan = parts.next().unwrap_or("").to_string();
        let msg = parts.next().unwrap_or("").to_string();
        Element::List(vec![
            Element::RedisString(cmd),
            Element::RedisString(chan),
            Element::RedisString(msg),
        ])
    } else {
        let args = input
            .split_whitespace()
            .map(|p| {
                if let Ok(n) = p.parse::<i64>() {
                    Element::Integer(n as i32)
                } else {
                    Element::RedisString(p.to_string())
                }
            })
            .collect();
        Element::List(args)
    }
}

/// Extrae una cadena desde una posición en un `Element::List`.
///
/// Si el elemento en esa posición es un `Element::RedisString`, lo devuelve.
/// Caso contrario, devuelve `""`.
///
/// # Ejemplo
/// ```
//let el = Element::List(vec![Element::RedisString("PING".into())]);
// assert_eq!(extract_str(&el, 0), "PING");
/// ```
pub fn extract_str(items: &[Element], pos: usize) -> &str {
    if let Some(Element::RedisString(s)) = items.get(pos) {
        s
    } else {
        ""
    }
}

pub fn element_to_string_comando(elem: &Element) -> String {
    match elem {
        Element::List(elems) => elems
            .iter()
            .map(|e| match e {
                Element::RedisString(s) => s.clone(),
                _ => format!("{e:?}"),
            })
            .collect::<Vec<_>>()
            .join(" "),
        _ => format!("{elem:?}"),
    }
}

pub fn extraer_mensaje_pubsub(elem: &Element) -> Option<String> {
    if let Element::List(items) = elem {
        if items.len() == 3 {
            if let Element::RedisString(kind) = &items[0] {
                if kind == "message" {
                    if let Element::RedisString(msg) = &items[2] {
                        return Some(msg.clone());
                    }
                }
            }
        }
    }
    None
}

pub fn parsear_estado_compacto(compacto: &str, filas: usize, columnas: usize) -> Element {
    let mut planilla =
        vec![Element::List(vec![Element::RedisString("".to_string()); columnas]); filas];
    for entrada in compacto.split(',') {
        if let Some((coord, valor_crudo)) = entrada.split_once('"') {
            if let Some((fila_str, col_str)) = coord.split_once(':') {
                if let (Ok(f), Ok(c)) = (fila_str.parse::<usize>(), col_str.parse::<usize>()) {
                    if f < filas && c < columnas {
                        let valor = valor_crudo
                            .replace("\\\"", "\"")
                            .trim_end_matches('"')
                            .to_string();
                        if let Element::List(ref mut fila) = planilla[f] {
                            fila[c] = Element::RedisString(valor);
                        }
                    }
                }
            }
        }
    }
    Element::List(planilla)
}

pub fn extraer_canal_y_mensaje_pubsub(elem: &Element) -> Option<(String, String)> {
    if let Element::List(items) = elem {
        if items.len() == 3 {
            if let Element::RedisString(kind) = &items[0] {
                if kind == "message" {
                    if let (Element::RedisString(canal), Element::RedisString(msg)) =
                        (&items[1], &items[2])
                    {
                        return Some((canal.clone(), msg.clone()));
                    }
                }
            }
        }
    }
    None
}
