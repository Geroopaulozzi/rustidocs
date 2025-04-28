//! Parser RESP (Redis Serialization Protocol) – DESERIALIZACIÓN.

use std::str;
use std::io::{self, ErrorKind};

/// Los cinco tipos de frame RESP2
#[derive(Debug, PartialEq)]
pub enum Frame {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Option<Vec<Frame>>),
}

/// Intenta parsear un `Frame` completo de `buf`. 
/// Si no hay datos suficientes, devuelve `None`.
pub fn parse_frame(buf: &mut Vec<u8>) -> io::Result<Option<Frame>> {
    if buf.is_empty() {
        return Ok(None);
    }
    match buf[0] {
        b'+' => parse_simple(buf).map(|s| s.map(Frame::SimpleString)),
        b'-' => parse_simple(buf).map(|s| s.map(Frame::Error)),
        b':' => parse_integer(buf).map(|i| i.map(Frame::Integer)),
        b'$' => parse_bulk(buf),
        b'*' => parse_array(buf),
        _ => Err(io::Error::new(ErrorKind::InvalidData, "Tipo RESP desconocido")),
    }
}

fn parse_simple(buf: &mut Vec<u8>) -> io::Result<Option<String>> {
    if let Some(pos) = find_crlf(buf) {
        let line = buf.drain(..pos+2).collect::<Vec<u8>>();
        let content = &line[1..pos];
        let s = str::from_utf8(content)
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid UTF-8"))?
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
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid UTF-8"))?
            .parse::<i64>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid integer"))?;
        Ok(Some(num))
    } else {
        Ok(None)
    }
}

fn parse_bulk(buf: &mut Vec<u8>) -> io::Result<Option<Frame>> {
    if let Some(pos) = find_crlf(buf) {
        let header = buf.drain(..pos+2).collect::<Vec<u8>>();
        let len = str::from_utf8(&header[1..pos])
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid UTF-8"))?
            .parse::<isize>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid bulk length"))?;
        if len < 0 {
            return Ok(Some(Frame::BulkString(None)));
        }
        let total = (len as usize) + 2; 
        if buf.len() < total {
            buf.splice(..0, header.into_iter());
            return Ok(None);
        }
        let data = buf.drain(..total).collect::<Vec<u8>>();
        Ok(Some(Frame::BulkString(Some(data[..len as usize].to_vec()))))
    } else {
        Ok(None)
    }
}

fn parse_array(buf: &mut Vec<u8>) -> io::Result<Option<Frame>> {
    if let Some(pos) = find_crlf(buf) {
        let header = buf.drain(..pos+2).collect::<Vec<u8>>();
        let count = str::from_utf8(&header[1..pos])
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid UTF-8"))?
            .parse::<isize>()
            .map_err(|_| io::Error::new(ErrorKind::InvalidData, "Invalid array length"))?;
        if count < 0 {
            return Ok(Some(Frame::Array(None)));
        }
        let mut items = Vec::with_capacity(count as usize);
        for _ in 0..count {
            match parse_frame(buf)? {
                Some(frame) => items.push(frame),
                None => {
                    let mut reinsert = Vec::new();
                    reinsert.extend(header);
                    reinsert.extend(items.into_iter().flat_map(|f| f.to_bytes()));
                    buf.splice(..0, reinsert);
                    return Ok(None);
                }
            }
        }
        Ok(Some(Frame::Array(Some(items))))
    } else {
        Ok(None)
    }
}

/// Busca la primera ocurrencia de "\r\n" y devuelve la posición del '\r'.
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

// Falta implementar
impl Frame {
    fn to_bytes(&self) -> Vec<u8> {
        vec![]
    }
}
