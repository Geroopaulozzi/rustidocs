//! Módulo de configuración

use std::collections::HashMap;
use std::fs;


/// Configuración principal del servidor.
#[derive(Debug)]
pub struct Config {
    /// Puerto TCP para escuchar.
    pub port: u16,
    pub log_file: String,
    pub snapshot_file: Option<String>,
}

impl Config {

    pub fn load(path: &str) -> Result<Self, String> {
        let data = fs::read_to_string(path)
            .map_err(|e| format!("No se pudo leer config {}: {}", path, e))?;
        let mut map = HashMap::new();
        for line in data.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 2 {
                return Err(format!("Línea inválida en config: {}", line));
            }
            map.insert(parts[0].to_string(), parts[1].to_string());
        }
        let port = map
            .get("port")
            .ok_or("`port` no especificado en config".to_string())?
            .parse()
            .map_err(|_| "`port` debe ser un número".to_string())?;
        let log_file = map
            .get("logfile")
            .cloned()
            .ok_or("`logfile` no especificado en config".to_string())?;
        let snapshot_file = match map.get("snapshotfile"){
            Some(path) => Some(path.clone()),
            None => None,
        };
        Ok(Config { port, log_file,snapshot_file })
    }
}
