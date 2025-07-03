/// Convierte coordenadas como "A1" a índices (fila, columna)
/// Convierte coordenadas como "A1" a índices (fila, columna)
pub fn convertir_a_indices(coord: &str) -> Option<(usize, usize)> {
    if coord.len() < 2 {
        return None;
    }

    let mut chars = coord.chars();

    // Primera letra: columna
    let col_char = chars.next()?.to_ascii_uppercase();
    if !col_char.is_ascii_alphabetic() {
        return None;
    }
    let col = (col_char as u8).checked_sub(b'A')? as usize;

    // Resto: número de fila
    let fila_str: String = chars.collect();
    let fila = fila_str.parse::<usize>().ok()?.checked_sub(1)?;

    Some((fila, col))
}


/// Evalúa una fórmula básica como "=A1+B2" usando el contenido actual del buffer
pub fn evaluar_formula(expr: &str, buffer: &Vec<Vec<String>>) -> Option<String> {
    if !expr.starts_with('=') {
        return Some(expr.to_string());
    }

    let formula = &expr[1..];
    let tokens = tokenize(formula)?;
    let tokens_con_valores = tokens
        .into_iter()
        .map(|t| reemplazar_referencia(t, buffer))
        .collect::<Option<Vec<String>>>()?;

    let evaluado = evaluar_expresion(&tokens_con_valores)?;
    Some(evaluado.to_string())
}
fn reemplazar_referencia(token: String, buffer: &Vec<Vec<String>>) -> Option<String> {
    if token.len() >= 2 && token.chars().all(|c| c.is_alphanumeric()) && token.chars().next()?.is_ascii_uppercase() {
        let col = (token.chars().next()? as u8 - b'A') as usize;
        let fila = token[1..].parse::<usize>().ok()?.checked_sub(1)?;

        if let Some(valor) = buffer.get(fila).and_then(|row| row.get(col)) {
            // Si es fórmula, evitamos evaluar recursivamente
            let limpio = valor.trim().trim_start_matches('=').to_string();
            return Some(limpio);
        } else {
            return Some("0".to_string()); // Opción: reemplazar vacío por 0
        }
    }

    Some(token)
}
fn tokenize(expr: &str) -> Option<Vec<String>> {
    let mut tokens = vec![];
    let mut actual = String::new();

    for c in expr.chars() {
        if c.is_whitespace() {
            continue;
        } else if "+-*/()".contains(c) {
            if !actual.is_empty() {
                tokens.push(actual.clone());
                actual.clear();
            }
            tokens.push(c.to_string());
        } else {
            actual.push(c);
        }
    }

    if !actual.is_empty() {
        tokens.push(actual);
    }

    Some(tokens)
}
fn evaluar_expresion(tokens: &[String]) -> Option<f64> {
    let mut iter = tokens.iter();
    let mut total = iter.next()?.parse::<f64>().ok()?;

    while let Some(op) = iter.next() {
        let siguiente = iter.next()?.parse::<f64>().ok()?;
        match op.as_str() {
            "+" => total += siguiente,
            "-" => total -= siguiente,
            "*" => total *= siguiente,
            "/" => total /= siguiente,
            _ => return None,
        }
    }

    Some(total)
}

