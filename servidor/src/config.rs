use std::collections::HashMap;
use std::fs;
use std::net::IpAddr;
use std::str::FromStr;

/// Estructura de configuración para un nodo del cluster Redis.
///
/// La configuración se carga desde un archivo `.conf` con claves y valores separados por espacios.
/// Los comentarios comienzan con `#` y las líneas vacías se ignoran.
///
/// # Claves requeridas en el archivo de configuración:
/// - `node_id`: Identificador único del nodo (string).
/// - `ip`: Dirección IP del nodo (IPv4 o IPv6).
/// - `puerto_clientes`: Puerto de escucha para conexiones de clientes.
/// - `puerto_cluster`: Puerto de comunicación entre nodos del cluster.
/// - `es_master`: `true` si el nodo es master, `false` si es réplica.
/// - `log_path`: Ruta del archivo de log del nodo.
#[derive(Debug, Clone)]
pub struct NodoConfig {
    /// ID único del nodo.
    pub node_id: String,

    /// Dirección IP del nodo.
    pub ip: IpAddr,

    /// Puerto TCP para clientes.
    pub puerto_clientes: u16,

    /// Puerto de comunicación con el cluster.
    pub puerto_cluster: u16,

    /// Indica si el nodo es master (`true`) o réplica (`false`).
    pub es_master: bool,

    /// Ruta del archivo de log para este nodo.
    pub log_path: String,

    pub log_info_mode: bool,
    pub user_db_path: String,
}

impl NodoConfig {
    /// Carga una configuración de nodo desde un archivo de texto.
    ///
    /// # Parámetros
    /// * `path` - Ruta del archivo de configuración.
    ///
    /// # Retorna
    /// Un `NodoConfig` si se parsea exitosamente, o un error en caso contrario.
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
            map.insert(parts[0].to_string(), parts[1..].join(" "));
        }

        let node_id = map
            .get("node_id")
            .ok_or("`node_id` no especificado")?
            .to_string();

        let ip = IpAddr::from_str(map.get("ip").ok_or("`ip` no especificado")?)
            .map_err(|_| "`ip` inválido")?;

        let puerto_clientes = map
            .get("puerto_clientes")
            .ok_or("`puerto_clientes` no especificado")?
            .parse()
            .map_err(|_| "`puerto_clientes` inválido")?;

        let puerto_cluster = map
            .get("puerto_cluster")
            .ok_or("`puerto_cluster` no especificado")?
            .parse()
            .map_err(|_| "`puerto_cluster` inválido")?;

        let es_master = map
            .get("es_master")
            .ok_or("`es_master` no especificado")?
            .parse::<bool>()
            .map_err(|_| "`es_master` inválido (true/false)")?;

        let log_path = map
            .get("log_path")
            .ok_or("`log_path` no especificado")?
            .to_string();

        let log_info_mode = map
            .get("log_info_mode")
            .map(String::as_str)
            .unwrap_or("false")
            .parse()
            .unwrap_or(false);

        let user_db_path = map
            .get("user_db_path")
            .map(String::to_string)
            .unwrap_or_else(|| "None".to_string());

        Ok(NodoConfig {
            node_id,
            ip,
            puerto_clientes,
            puerto_cluster,
            es_master,
            log_path,
            log_info_mode,
            user_db_path,
        })
    }
}
