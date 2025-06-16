//! Módulo de configuración para el cluster Redis-like.
//!
//! Permite cargar parámetros desde un archivo de texto tipo `redis.conf`
//! Ejemplo de archivo:
//! 
//! port_base 7000
//! masters 3

use std::collections::HashMap;
use std::fs;

/// Configuración principal del cluster.
#[derive(Debug)]
pub struct Config {
    /// Puerto base desde donde arrancan los nodos (ej: 7000).
    pub port_base: u16,
    /// Cantidad de masters a levantar.
    pub cantidad_masters: usize,
}

impl Config {
    /// Carga la configuración desde un archivo `redis.conf` plano.
    ///
    /// El archivo debe tener líneas `clave valor`, se ignoran comentarios (`#`) y líneas vacías.
    pub fn load(path: &str) -> Result<Self, String> {
        let data = fs::read_to_string(path)
            .map_err(|e| format!("No se pudo leer config {}: {}", path, e))?;

        let mut map = HashMap::new();

        for line in data.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue; // Comentario o línea vacía
            }

            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.len() < 2 {
                return Err(format!("Línea inválida en config: {}", line));
            }

            map.insert(parts[0].to_string(), parts[1].to_string());
        }

        let port_base = map
            .get("port_base")
            .ok_or("`port_base` no especificado en config".to_string())?
            .parse()
            .map_err(|_| "`port_base` debe ser un número".to_string())?;

        let cantidad_masters = map
            .get("masters")
            .ok_or("`masters` no especificado en config".to_string())?
            .parse()
            .map_err(|_| "`masters` debe ser un número".to_string())?;

        Ok(Config {
            port_base,
            cantidad_masters,
        })
    }
}
