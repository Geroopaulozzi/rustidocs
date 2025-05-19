//! Representación interna de los elementos RESP (Redis Serialization Protocol).
//!
//! Esta enum `Element` es la estructura común que usan el parser, los handlers
//! y los serializadores para manipular datos como strings, enteros, listas, sets y errores.

use crate::element::Tag::{Binary, ErrorType, Integer, List, RedisString, Set};
use crate::errors;
use errors::Error::{CouldntReadFile, CouldntWriteFile, InvalidTag, StringCouldntBeParsed};
use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::fmt;
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{Read, Write};

enum Tag {
    RedisString = 0,
    Integer = 1,
    ErrorType = 2,
    List = 3,
    Set = 4,
    Binary = 5,
}

impl TryFrom<u8> for Tag {
    type Error = crate::errors::Error;
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(RedisString),
            1 => Ok(Integer),
            2 => Ok(ErrorType),
            3 => Ok(List),
            4 => Ok(Set),
            5 => Ok(Binary),
            _ => Err(InvalidTag),
        }
    }
}
impl From<Tag> for u8 {
    fn from(tag: Tag) -> u8 {
        tag as u8
    }
}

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
impl Element {
    #[allow(dead_code)]
    pub fn dump(&self, file: &mut File) -> Result<(), errors::Error> {
        match self {
            Element::RedisString(string) => {
                let length = string.len() as u32; //aca tengo un u32
                file.write(&[RedisString.into()])
                    .map_err(|_| CouldntWriteFile)?; //grabo el tipo (un u8)
                file.write(&length.to_le_bytes())
                    .map_err(|_| CouldntWriteFile)?; //grabo la longitud del string (un u32)
                file.write_all(string.as_bytes())
                    .map_err(|_| CouldntWriteFile)?; //grabo el string completo
            }
            Element::Integer(num) => {
                file.write(&[Integer.into()])
                    .map_err(|_| CouldntWriteFile)?; //grabo el tipo
                file.write(&num.to_le_bytes())
                    .map_err(|_| CouldntWriteFile)?; //grabo el numero
            }
            Element::List(list) => {
                let length = list.len() as u32;
                file.write(&[List.into()]).map_err(|_| CouldntWriteFile)?; //grabo el tipo
                file.write(&length.to_le_bytes())
                    .map_err(|_| CouldntWriteFile)?;
                for element in list {
                    element.dump(file)?;
                }
            }
            Element::Set(set) => {
                let length = set.len() as u32;
                file.write(&[Set.into()]).map_err(|_| CouldntWriteFile)?;
                file.write(&length.to_le_bytes())
                    .map_err(|_| CouldntWriteFile)?;
                for element in set {
                    element.dump(file)?;
                }
            }
            Element::ErrorType(error) => {
                let length = error.len() as u32;
                file.write(&[ErrorType.into()])
                    .map_err(|_| CouldntWriteFile)?;
                file.write(&length.to_le_bytes())
                    .map_err(|_| CouldntWriteFile)?;
                file.write(error.as_bytes()).map_err(|_| CouldntWriteFile)?;
            }
            Element::Binary(binary) => {
                let length = binary.len() as u32;
                file.write(&[Binary.into()]).map_err(|_| CouldntWriteFile)?;
                file.write(&length.to_le_bytes())
                    .map_err(|_| CouldntWriteFile)?;
                file.write(binary.as_slice())
                    .map_err(|_| CouldntWriteFile)?;
            }
        }
        Ok(())
    }
    #[allow(dead_code)]
    pub fn load(file: &mut File) -> Result<Element, errors::Error> {
        let mut tag_u8_buf = vec![0u8; 1]; //aca levanto unicamente 8 bits, para el u8
        file.read_exact(&mut tag_u8_buf)
            .map_err(|_| CouldntReadFile)?;
        let tag = match tag_u8_buf[0].try_into() {
            //intento castear el array a tag
            Ok(tag) => tag,
            Err(_) => return Err(InvalidTag),
        };
        match tag {
            RedisString => {
                let mut buffer_length = [0u8; 4]; //intento leer 32 bytes
                file.read_exact(&mut buffer_length)
                    .map_err(|_| CouldntReadFile)?;
                let length = u32::from_le_bytes(buffer_length);
                let mut buffer_string = vec![0u8; length as usize];
                file.read_exact(&mut buffer_string)
                    .map_err(|_| CouldntReadFile)?;
                match String::from_utf8(buffer_string) {
                    Ok(string) => Ok(Element::RedisString(string)),
                    Err(_) => Err(StringCouldntBeParsed),
                }
            }
            Integer => {
                let mut buffer = [0u8; 4];
                file.read_exact(&mut buffer).map_err(|_| CouldntReadFile)?;
                Ok(Element::Integer(i32::from_le_bytes(buffer)))
            }
            List => {
                let mut buffer_length = [0u8; 4]; //intento leer 32 bytes
                file.read_exact(&mut buffer_length)
                    .map_err(|_| CouldntReadFile)?;
                let length = u32::from_le_bytes(buffer_length);

                let mut vec = Vec::with_capacity(length as usize);
                for _ in 0..length {
                    vec.push(Element::load(file)?);
                }
                Ok(Element::List(vec.clone()))
            }
            Set => {
                let mut buffer_length = [0u8; 4]; //intento leer 32 bytes
                file.read_exact(&mut buffer_length)
                    .map_err(|_| CouldntReadFile)?;
                let length = u32::from_le_bytes(buffer_length);
                let mut set = HashSet::with_capacity(length as usize);
                for _ in 0..length {
                    set.insert(Element::load(file)?);
                }
                Ok(Element::Set(set))
            }
            Binary => {
                let mut buffer_length = [0u8; 4]; //intento leer 32 bytes
                file.read_exact(&mut buffer_length)
                    .map_err(|_| CouldntReadFile)?;
                let length = u32::from_le_bytes(buffer_length);

                let mut buffer = vec![0u8; length as usize];
                file.read_exact(&mut buffer).map_err(|_| CouldntReadFile)?;
                Ok(Element::Binary(buffer))
            }
            ErrorType => {
                let mut buffer_length = [0u8; 4]; //intento leer 32 bytes
                file.read_exact(&mut buffer_length)
                    .map_err(|_| CouldntReadFile)?;
                let length = u32::from_le_bytes(buffer_length);

                let mut buffer = vec![0u8; length as usize];
                file.read_exact(&mut buffer).map_err(|_| CouldntReadFile)?;
                let string = String::from_utf8(buffer).map_err(|_| StringCouldntBeParsed)?;
                Ok(Element::ErrorType(string))
            }
        }
    }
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

#[cfg(test)]
mod tests {
    use crate::element::Element::*;

    #[test]
    fn dump_redis_string() {
        use crate::element::Element;
        use std::fs::File;
        let mut file = File::create("/tmp/dump_redis_string").unwrap();
        let mut readable_file = File::open("/tmp/dump_redis_string").unwrap();
        let string = Element::RedisString("hello".to_string());
        _ = string.dump(&mut file);
        let loaded_string = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        assert_eq!(loaded_string, string);
    }

    #[test]
    fn dump_redis_integer() {
        use crate::element::Element;
        use std::fs::File;
        let mut file = File::create("/tmp/dump_redis_integer").unwrap();
        let mut readable_file = File::open("/tmp/dump_redis_integer").unwrap();
        let integer = Element::Integer(32i32);
        _ = integer.dump(&mut file);
        let loaded_integer = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        assert_eq!(loaded_integer, integer);
    }

    #[test]
    fn dump_redis_list_integer() {
        use crate::element::Element;
        use std::fs::File;
        let mut file = File::create("/tmp/dump_redis_list_integer").unwrap();
        let mut readable_file = File::open("/tmp/dump_redis_list_integer").unwrap();
        let integers = Element::List(vec![
            Element::Integer(32i32),
            Element::Integer(64i32),
            Element::Integer(128i32),
        ]);
        _ = integers.dump(&mut file);
        let loaded_integers = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        assert_eq!(loaded_integers, integers);
    }

    #[test]
    fn dump_redis_list_string() {
        use crate::element::Element;
        use std::fs::File;
        let mut file = File::create("/tmp/dump_redis_list_string").unwrap();
        let mut readable_file = File::open("/tmp/dump_redis_list_string").unwrap();
        let strings = Element::List(vec![
            RedisString("hola1".to_string()),
            RedisString("hola2".to_string()),
            RedisString("hola3".to_string()),
        ]);
        _ = strings.dump(&mut file);
        let loaded_strings = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        assert_eq!(loaded_strings, strings);
    }

    #[test]
    fn dump_only_read_first_element() {
        use crate::element::Element;
        use std::fs::File;
        let mut file = File::create("/tmp/dump_only_read_first_element").unwrap();
        let mut readable_file = File::open("/tmp/dump_only_read_first_element").unwrap();
        let strings_1 = Element::List(vec![
            RedisString("hola1".to_string()),
            RedisString("hola2".to_string()),
            RedisString("hola3".to_string()),
        ]);
        let strings_2 = Element::List(vec![
            RedisString("hola4".to_string()),
            RedisString("hola5".to_string()),
            RedisString("hola6".to_string()),
        ]);
        _ = strings_1.dump(&mut file);
        _ = strings_2.dump(&mut file);
        let loaded_strings_1 = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        assert_eq!(loaded_strings_1, strings_1);
    }

    #[test]
    fn dump_read_first_and_second_element() {
        use crate::element::Element;
        use std::fs::File;
        let mut file = File::create("/tmp/dump_read_first_and_second_element").unwrap();
        let mut readable_file = File::open("/tmp/dump_read_first_and_second_element").unwrap();
        let strings_1 = Element::List(vec![
            RedisString("hola1".to_string()),
            RedisString("hola2".to_string()),
            RedisString("hola3".to_string()),
        ]);
        let strings_2 = Element::List(vec![
            RedisString("hola4".to_string()),
            RedisString("hola5".to_string()),
            RedisString("hola6".to_string()),
        ]);
        _ = strings_1.dump(&mut file);
        _ = strings_2.dump(&mut file);
        let loaded_strings_1 = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        let loaded_strings_2 = match Element::load(&mut readable_file) {
            Ok(v) => v,
            Err(e) => panic!("{:?}", e),
        };
        assert_eq!(loaded_strings_1, strings_1);
        assert_eq!(loaded_strings_2, strings_2);
    }
}
