use common::element::Element;

/// Parsea la línea de texto a un List
pub fn parse_input_to_element(input: &str) -> Element {
    if input.to_uppercase().starts_with("PUBLISH ") {
        let mut parts = input.splitn(3, ' ');
        let cmd = parts.next().unwrap().to_string();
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

/// Extrae un &str de un List, devuelve "" si no existe
pub fn extract_str(items: &[Element], pos: usize) -> &str {
    if let Some(Element::RedisString(s)) = items.get(pos) {
        s
    } else {
        ""
    }
}
