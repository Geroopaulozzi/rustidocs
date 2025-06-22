#[derive(Debug, Clone)]
pub enum MensajeRecibido {
    Join {
        usuario: String,
    },
    Edit {
        inicio: usize,
        fin: usize,
        contenido: String,
    },
    State {
        contenido: String,
        usuarios: Vec<String>,
    },
    Leave {
        usuario: String,
    },
}

impl MensajeRecibido {
    pub fn parsear(raw: &str, id_local: &str) -> Option<Self> {
        let (tipo, resto) = raw.split_once('|')?;
        match tipo {
            "JOIN" => Self::parsear_join(resto),
            "EDIT" => Self::parsear_edit(resto, id_local),
            "STATE" => Self::parsear_state(resto),
            "LEAVE" => Self::parsear_leave(resto),
            _ => None,
        }
    }

    fn parsear_leave(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Leave {
            usuario: resto.to_string(),
        })
    }
    fn parsear_join(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Join {
            usuario: resto.to_string(),
        })
    }
    
    fn parsear_edit(resto: &str, id_local: &str) -> Option<Self> {
        let (rango, resto) = resto.split_once('|')?;
        let (inicio, fin) = rango.split_once(':')?;
        let (contenido, id_emisor) = resto.split_once('|')?;

        if id_emisor == id_local {
            return None; // Ignorar si el mensaje es mío
        }

        Some(MensajeRecibido::Edit {
            inicio: inicio.parse().ok()?,
            fin: fin.parse().ok()?,
            contenido: contenido.to_string(),
        })
    }

    fn parsear_state(resto: &str) -> Option<Self> {
        let (contenido, lista_usuarios) = resto.split_once('|')?;
        let usuarios: Vec<String> = lista_usuarios
            .trim_matches(&['[', ']'][..])
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        Some(MensajeRecibido::State {
            contenido: contenido.to_string(),
            usuarios,
        })
    }
}
