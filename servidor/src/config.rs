//! Módulo de configuración del servidor.
//!
//! Este módulo define la estructura de configuración `Config`
//! y una función para cargarla desde un archivo de texto plano
//! similar al formato `.conf`.

use std::collections::HashMap;
use std::fs;

/// Configuración principal del servidor.
///
/// Contiene parámetros esenciales como el puerto de escucha
/// y la ruta al archivo de logs.
#[derive(Debug)]
pub struct Config {
    /// Puerto TCP en el que el servidor escuchará conexiones entrantes.
    pub port: u16,
    /// Ruta al archivo donde se escribirán los logs del servidor.
    pub log_file: String,
    pub snapshot_file: Option<String>,
}

impl Config {
    /// Carga la configuración desde un archivo `.conf` plano.
    ///
    /// El archivo debe contener líneas con clave y valor separadas por espacios:
    ///
    /// port 6379
    /// logfile log.txt
    ///
    /// Se ignoran líneas vacías y aquellas que comienzan con `#` (comentarios).
    ///
    /// # Argumentos
    /// - `path`: Ruta al archivo de configuración.
    ///
    /// # Retorna
    /// - `Ok(Config)` si la configuración es válida.
    /// - `Err(String)` si hubo errores al leer o parsear el archivo.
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

        let port = map
            .get("port")
            .ok_or("`port` no especificado en config".to_string())?
            .parse()
            .map_err(|_| "`port` debe ser un número".to_string())?;

        let log_file = map
            .get("logfile")
            .cloned()
            .ok_or("`logfile` no especificado en config".to_string())?;
        let snapshot_file = map.get("snapshotfile").cloned();

        Ok(Config {
            port,
            log_file,
            snapshot_file,
        })
    }
}
