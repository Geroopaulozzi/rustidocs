use std::collections::HashSet;
use crate::element::Element;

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
            elems.sort_by(|a, b| serialize_element(a).cmp(&serialize_element(b))); // ordenamiento estable

            let mut out = format!("*{}\r\n", elems.len());
            for el in elems {
                out.push_str(&serialize_element(el));
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::element::Element;

    #[test]
    fn test_serialize_string() {
        let el = Element::RedisString("hello".to_string());
        assert_eq!(serialize_element(&el), "+hello\r\n");
    }

    #[test]
    fn test_serialize_integer() {
        let el = Element::Integer(42);
        assert_eq!(serialize_element(&el), ":42\r\n");
    }

    #[test]
    fn test_serialize_error() {
        let el = Element::ErrorType("ERR something went wrong".to_string());
        assert_eq!(serialize_element(&el), "-ERR something went wrong\r\n");
    }

    #[test]
    fn test_serialize_binary() {
        let el = Element::Binary(b"hola".to_vec());
        assert_eq!(serialize_element(&el), "$4\r\nhola\r\n");
    }

    #[test]
    fn test_serialize_list() {
        let el = Element::List(vec![
            Element::RedisString("SET".to_string()),
            Element::RedisString("foo".to_string()),
            Element::Integer(100),
        ]);
        assert_eq!(serialize_element(&el), "*3\r\n+SET\r\n+foo\r\n:100\r\n");
    }

    #[test]
    fn test_serialize_nested_list() {
        let el = Element::List(vec![
            Element::RedisString("MULTI".to_string()),
            Element::List(vec![
                Element::RedisString("SET".to_string()),
                Element::RedisString("a".to_string()),
                Element::Integer(1),
            ]),
        ]);
        assert_eq!(
            serialize_element(&el),
            "*2\r\n+MULTI\r\n*3\r\n+SET\r\n+a\r\n:1\r\n"
        );
    }
}
