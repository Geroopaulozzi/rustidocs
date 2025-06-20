// //! Utilidades del cliente Redis.
// //!
// //! Este módulo proporciona funciones auxiliares para:
// //! - parsear la entrada del usuario (`parse_input_to_element`),
// //! - extraer valores seguros de un `Element::List` (`extract_str`).

// use common::element::Element;

// /// Parsea una línea de texto de entrada en un `Element::List`.
// ///
// /// Interpreta comandos como:
// /// - `PUBLISH canal mensaje` (permite espacios en el mensaje),
// /// - otros comandos (como `SET key value`, `GET key`, etc.).
// ///
// /// # Ejemplos
// /// ```
// /// let el = parse_input_to_element("SET foo 123");
// /// assert!(matches!(el, Element::List(_)));
// /// ```
// pub fn parse_input_to_element(input: &str) -> Element {
//     if input.to_uppercase().starts_with("PUBLISH ") {
//         let mut parts = input.splitn(3, ' ');
//         let cmd = parts.next().unwrap().to_string();
//         let chan = parts.next().unwrap_or("").to_string();
//         let msg = parts.next().unwrap_or("").to_string();
//         Element::List(vec![
//             Element::RedisString(cmd),
//             Element::RedisString(chan),
//             Element::RedisString(msg),
//         ])
//     } else {
//         let args = input
//             .split_whitespace()
//             .map(|p| {
//                 if let Ok(n) = p.parse::<i64>() {
//                     Element::Integer(n as i32)
//                 } else {
//                     Element::RedisString(p.to_string())
//                 }
//             })
//             .collect();
//         Element::List(args)
//     }
// }

// /// Extrae una cadena desde una posición en un `Element::List`.
// ///
// /// Si el elemento en esa posición es un `Element::RedisString`, lo devuelve.
// /// Caso contrario, devuelve `""`.
// ///
// /// # Ejemplo
// /// ```
// /// let el = Element::List(vec![Element::RedisString("PING".into())]);
// /// assert_eq!(extract_str(&el, 0), "PING");
// /// ```
// pub fn extract_str(items: &[Element], pos: usize) -> &str {
//     if let Some(Element::RedisString(s)) = items.get(pos) {
//         s
//     } else {
//         ""
//     }
// }
