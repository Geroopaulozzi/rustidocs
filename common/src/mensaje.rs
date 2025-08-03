use crate::documento::TipoDocumento;
use crate::element::Element;

/// Representa los distintos tipos de mensajes que pueden recibirse por Pub/Sub
/// en el sistema colaborativo de edición de documentos.
///
/// Cada variante refleja una operación del protocolo distribuido usado entre clientes y microservicio:
/// - `Join`: un usuario se une al documento.
/// - `Edit`: un usuario edita parcialmente el contenido.
/// - `State`: sincronización del estado completo del documento.
/// - `Leave`: un usuario abandona el documento.
#[derive(Debug, Clone)]
pub enum MensajeRecibido {
    /// Indica que un usuario se unió a la edición de un documento.
    Join { usuario: String },

    /// Representa una edición parcial del contenido de un documento.
    /// Se modifica el rango `[inicio..fin]` con el nuevo `contenido`.
    Edit {
        inicio: usize,
        fin: usize,
        contenido: String,
        usuario: String,
    },

    /// Representa el estado completo del documento, incluyendo contenido y usuarios conectados.
    State {
        contenido: Element,
        usuarios: Vec<String>,
        tipo_documento: TipoDocumento,
        request_id: Option<String>,
    },

    /// Indica que un usuario abandonó la sesión de edición del documento.
    Leave { usuario: String },

    /// Mensaje que informa la creación de un nuevo documento colaborativo.
    Nuevo {
        nombre: String,
        tipo_documento: TipoDocumento,
        request_id: Option<String>, // ✅ opcional por compatibilidad
    },
    /// Solicita al microservicio la apertura de un documento.
    /// Incluye el nombre, el ID del cliente solicitante y un ID de request para correlación.
    Abrir {
        nombre: String,
        cliente_id: String,
        request_id: String,
    },

    /// El microservicio respondió exitosamente con el canal asignado para un documento.
    CanalAsignado {
        canal: String,
        tipo_documento: TipoDocumento,
        request_id: String,
    },

    List {
        requester: String,
        resp_channel: String,
    },

    /// El microservicio respondió con un error (por ejemplo, documento ya existente o inexistente).
    Error { motivo: String, request_id: String },
}

impl MensajeRecibido {
    /// Intenta parsear un mensaje crudo recibido por Pub/Sub y convertirlo en una variante de `MensajeRecibido`.
    ///
    /// # Argumentos
    /// * `raw` - Cadena completa del mensaje recibido.
    /// * `id_local` - ID del cliente receptor, usado para ignorar mensajes generados por uno mismo.
    ///
    /// # Ejemplos de mensajes válidos:
    /// - `"JOIN|usuario123"`
    /// - `"EDIT|5:10|nuevo texto|otro_usuario"`
    /// - `"STATE|contenido actual|[usuario1,usuario2]"`
    /// - `"LEAVE|usuario123"`
    ///
    /// # Retorna
    /// `Some(MensajeRecibido)` si el mensaje es válido, o `None` si es inválido o corresponde al mismo cliente (`EDIT` propio).
    pub fn parsear(raw: &str, id_local: &str) -> Option<Self> {
        let (tipo, resto) = raw.split_once('|')?;

        match tipo {
            "JOIN" => Self::parsear_join(resto),
            "EDIT" => Self::parsear_edit(resto, id_local),
            "STATE" => Self::parsear_state(resto),
            "LEAVE" => Self::parsear_leave(resto),
            "NUEVO" => Self::parsear_nuevo(resto),
            "ABRIR" => Self::parsear_abrir(resto),
            "CANAL" => Self::parsear_canal_asignado(resto),
            "ERROR" => Self::parsear_error(resto),
            "LIST" => Self::parsear_list(resto),
            _ => None,
        }
    }

    fn parsear_list(resto: &str) -> Option<Self> {
        // resto == "<cliente_id>|<canal_resp>"
        let mut parts = resto.splitn(2, '|');
        let requester = parts.next()?;
        let resp_channel = parts.next()?;
        Some(MensajeRecibido::List {
            requester: requester.to_string(),
            resp_channel: resp_channel.to_string(),
        })
    }

    /// Parsea un mensaje de tipo `LEAVE|usuario`.
    fn parsear_leave(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Leave {
            usuario: resto.to_string(),
        })
    }

    fn parsear_canal_asignado(resto: &str) -> Option<Self> {
        let partes: Vec<&str> = resto.split('|').collect();
        if partes.len() != 3 {
            return None;
        }

        let canal = partes[0].to_string();
        let tipo_str = partes[1];
        let request_id = partes[2].to_string();

        let tipo_documento = match tipo_str.to_uppercase().as_str() {
            "TEXTO" => TipoDocumento::Texto,
            "PLANILLA" => TipoDocumento::Planilla,
            _ => return None,
        };

        Some(MensajeRecibido::CanalAsignado {
            canal,
            tipo_documento,
            request_id,
        })
    }

    fn parsear_error(resto: &str) -> Option<Self> {
        let (motivo, request_id) = resto.split_once('|')?;
        Some(MensajeRecibido::Error {
            motivo: motivo.to_string(),
            request_id: request_id.to_string(),
        })
    }

    fn parsear_abrir(resto: &str) -> Option<Self> {
        let mut partes = resto.splitn(3, '|');
        let nombre = partes.next()?.trim().to_string();
        let cliente_id = partes.next()?.trim().to_string();
        let request_id = partes.next()?.trim().to_string();

        Some(MensajeRecibido::Abrir {
            nombre,
            cliente_id,
            request_id,
        })
    }

    fn parsear_nuevo(resto: &str) -> Option<Self> {
        let partes: Vec<&str> = resto.split('|').collect();
        if partes.len() < 2 {
            return None;
        }

        let nombre = partes[0].trim().to_string();
        let tipo_documento = match partes[1].trim().to_uppercase().as_str() {
            "TEXTO" => TipoDocumento::Texto,
            "PLANILLA" => TipoDocumento::Planilla,
            _ => return None,
        };

        // request_id es opcional, útil si lo necesitás para confirmar creaciones
        let request_id = if partes.len() >= 3 {
            Some(partes[2].trim().to_string())
        } else {
            None
        };

        Some(MensajeRecibido::Nuevo {
            nombre,
            tipo_documento,
            request_id,
        })
    }

    /// Parsea un mensaje de tipo `JOIN|usuario`.
    fn parsear_join(resto: &str) -> Option<Self> {
        Some(MensajeRecibido::Join {
            usuario: resto.to_string(),
        })
    }

    /// Parsea un mensaje de tipo `EDIT|inicio:fin|contenido|emisor`.
    ///
    /// Ignora el mensaje si el emisor es el mismo que `id_local`.
    fn parsear_edit(resto: &str, id_local: &str) -> Option<Self> {
        let (rango, resto) = resto.split_once('|')?;
        let (inicio, fin) = rango.split_once(':')?;
        let (contenido, id_emisor) = resto.split_once('|')?;

        if id_emisor == id_local {
            return None;
        }

        Some(MensajeRecibido::Edit {
            inicio: inicio.parse().ok()?,
            fin: fin.parse().ok()?,
            contenido: contenido.to_string(),
            usuario: id_emisor.to_string(),
        })
    }

    fn parsear_estado_compacto(compacto: &str, filas: usize, columnas: usize) -> Element {
        let mut planilla =
            vec![Element::List(vec![Element::RedisString("".to_string()); columnas]); filas];
        for entrada in compacto.split(',') {
            if let Some((coord, valor_crudo)) = entrada.split_once('"') {
                if let Some((fila_str, col_str)) = coord.split_once(':') {
                    if let (Ok(f), Ok(c)) = (fila_str.parse::<usize>(), col_str.parse::<usize>()) {
                        if f < filas && c < columnas {
                            let valor = valor_crudo
                                .replace("\\\"", "\"")
                                .trim_end_matches('"')
                                .to_string();
                            if let Element::List(ref mut fila) = planilla[f] {
                                fila[c] = Element::RedisString(valor);
                            }
                        }
                    }
                }
            }
        }
        Element::List(planilla)
    }

    fn parsear_state(resto: &str) -> Option<Self> {
        let partes: Vec<&str> = resto.split('|').collect();

        if partes.len() < 4 {
            return None;
        }

        let contenido_str = partes[0];
        let lista_usuarios = partes[1];
        let tipo_str = partes[2];
        let request_id = partes.get(3)?.trim().to_string();

        let tipo_documento = match tipo_str.trim().to_uppercase().as_str() {
            "TEXTO" => TipoDocumento::Texto,
            "PLANILLA" => TipoDocumento::Planilla,
            _ => return None,
        };

        let contenido = match tipo_documento {
            TipoDocumento::Planilla => Self::parsear_estado_compacto(contenido_str, 10, 10),
            TipoDocumento::Texto => Element::RedisString(contenido_str.to_string()),
        };

        let usuarios: Vec<String> = lista_usuarios
            .trim_matches(&['[', ']'][..])
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        Some(MensajeRecibido::State {
            contenido,
            usuarios,
            tipo_documento,
            request_id: Some(request_id),
        })
    }
}
