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
}

impl MensajeRecibido {
    pub fn parsear(raw: &str) -> Option<Self> {
        let (tipo, resto) = raw.split_once('|')?;
        match tipo {
            "JOIN" => Self::parsear_join(resto),
            "EDIT" => Self::parsear_edit(resto),
            "STATE" => Self::parsear_state(resto),
            _ => None,
        }
    }

    fn parsear_join(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Join {
            usuario: resto.to_string(),
        })
    }

    fn parsear_edit(resto: &str) -> Option<Self> {
        let (rango, contenido) = resto.split_once('|')?;
        let (inicio, fin) = rango.split_once(':')?;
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
