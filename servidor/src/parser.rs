//! Parser RESP -> Element
//! Deserializa datos RESP (Redis Serialization Protocol) y los convierte en 'common::element::Element'.

use std::str;
use std::io::{self, ErrorKind};
use common::element::{Element};
use std::collections::HashSet;
use common::serializer::serialize_element;



/// Intenta parsear un elemento RESP completo de 'buf.
/// Devuelve:
/// - `Ok(Some(Element))` si se leyó un elemento completo.
/// - `Ok(None)` si faltan bytes (fragmentación TCP).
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
        _   => Err(io::Error::new(ErrorKind::InvalidData, "Tipo RESP desconocido")),
    }
}

fn parse_simple(buf: &mut Vec<u8>) -> io::Result<Option<String>> {
    if let Some(pos) = find_crlf(buf) {
        let line = buf.drain(..pos+2).collect::<Vec<u8>>();
        let content = &line[1..pos];
        let s = str::from_utf8(content)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "UTF-8 inválido"))?
            .to_string();
        Ok(Some(s))
    } else {
        Ok(None)
    }
}

fn parse_integer(buf: &mut Vec<u8>) -> io::Result<Option<i64>> {
    if let Some(pos) = find_crlf(buf) {
        let line = buf.drain(..pos+2).collect::<Vec<u8>>();
        let num = str::from_utf8(&line[1..pos])
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "UTF-8 inválido"))?
            .parse::<i64>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Entero inválido"))?;
        Ok(Some(num))
    } else {
        Ok(None)
    }
}

fn parse_bulk(buf: &mut Vec<u8>) -> io::Result<Option<Element>> {
    if let Some(pos) = find_crlf(buf) {
        let header = buf.drain(..pos+2).collect::<Vec<u8>>();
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
        buf.drain(..2);
        match String::from_utf8(data.clone()) {
            Ok(s) => Ok(Some(Element::RedisString(s))),
            Err(_) => Ok(Some(Element::Binary(data))),
        }
    } else {
        Ok(None)
    }
}


fn parse_array(buf: &mut Vec<u8>) -> io::Result<Option<Element>> {
    if let Some(pos) = find_crlf(buf) {
        let header = buf.drain(..pos+2).collect::<Vec<u8>>();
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

/*pub fn parse_set(buf: &mut Vec<u8>) -> io::Result<Option<Element>> {
    let original_buf = buf.clone();
    match parse_array(buf)? {
        Some(Element::List(elems)) => {
            let mut sorted = elems.clone();
            sorted.sort_by(|a, b| serialize_element(a).cmp(&serialize_element(b)));
            if elems == sorted {
                let set: HashSet<Element> = elems.into_iter().collect();
                Ok(Some(Element::Set(set)))
            } else {
                *buf = original_buf;
                Ok(None)
            }
        }
        Some(other) => Ok(Some(other)),
        None => Ok(None),
    }
}*/

/// Busca la primera ocurrencia de "\r\n" y devuelve la posición del '\r'.
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}
