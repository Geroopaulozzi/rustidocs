use std::collections::HashMap;


pub type CommandHandler = fn(&[String], &mut HashMap<String, String>) -> String;

// Función para construir el hash de comandos
pub fn build_command_table() -> HashMap<String, CommandHandler> {
    let mut table: HashMap<String, CommandHandler> = HashMap::new();
    table.insert("PING".to_string(), handle_ping);
    table.insert("SET".to_string(), handle_set);
    table.insert("GET".to_string(), handle_get);
    table.insert("DEL".to_string(), handle_del);
    table
}

/// Handler para el comando SET
pub fn handle_set(args: &[String], db: &mut HashMap<String, String>) -> String {
    if args.len() != 3 {
        return "-Error: cantidad inválida de argumentos para SET\r\n".to_string();
    }
    let clave = &args[1];
    let valor = &args[2];
    db.insert(clave.clone(), valor.clone());
    "+OK\r\n".to_string()
}

/// Handler para el comando GET
pub fn handle_get(args: &[String], db: &HashMap<String, String>) -> String {
    if args.len() != 2 {
        return "-Error: cantidad inválida de argumentos para GET\r\n".to_string();
    }
    let clave = &args[1];
    match db.get(clave) {
        Some(valor) => format!("${}\r\n{}\r\n", valor.len(), valor),
        None => "$-1\r\n".to_string(),
    }
}

/// Handler para el comando DEL
pub fn handle_del(args: &[String], db: &mut HashMap<String, String>) -> String {
    if args.len() != 2 {
        return "-Error: cantidad inválida de argumentos para DEL\r\n".to_string();
    }
    let clave = &args[1];
    if db.remove(clave).is_some() {
        ":1\r\n".to_string() /
    } else {
        ":0\r\n".to_string() 
    }
}

/// Handler para el comando PING
pub fn handle_ping(args: &[String]) -> String {
    if args.len() == 1 {
        "+PONG\r\n".to_string()
    } else if args.len() == 2 {
        format!("+{}\r\n", args[1])
    } else {
        "-Error: cantidad inválida de argumentos para PING\r\n".to_string()
    }
}