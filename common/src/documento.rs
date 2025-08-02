use crate::element::Element;
use crate::element::Element::{List, RedisString};
use std::collections::HashSet;
use std::time::SystemTime;

#[derive(Debug, Clone, Copy, PartialEq)]

pub enum TipoDocumento {
    Texto,
    Planilla,
}

/// Representa un documento colaborativo (texto o planilla) gestionado por el cliente.
#[derive(Clone)]
pub struct Documento {
    /// Nombre del documento (canal asociado).
    pub nombre: String,

    /// Contenido del documento (texto o lista anidada).
    pub contenido: Element,

    /// Conjunto de usuarios conectados al documento.
    pub usuarios: HashSet<String>,

    /// Timestamp de la última modificación.
    pub ultima_actualizacion: SystemTime,

    pub tipo_documento: TipoDocumento,
}

impl Documento {
    /// Crea un nuevo documento vacío.
    pub fn nuevo(nombre: &str, tipo: TipoDocumento) -> Self {
        let contenido = match tipo {
            TipoDocumento::Texto => RedisString(String::new()),
            TipoDocumento::Planilla => {
                let filas = 10;
                let columnas = 10;
                let mut lista = vec![];
                for _ in 0..filas {
                    let fila = vec![Element::RedisString(String::new()); columnas];
                    lista.push(Element::List(fila));
                }
                List(lista)
            }
        };

        Self {
            nombre: nombre.to_string(),
            contenido,
            usuarios: HashSet::new(),
            ultima_actualizacion: SystemTime::UNIX_EPOCH,
            tipo_documento: tipo,
        }
    }

    /// Actualiza el contenido completo del documento, interpretándolo según el tipo_documento.
    /// Actualiza el contenido completo del documento, según su tipo.
    pub fn actualizar_contenido(&mut self, nuevo: &Element) {
        match self.tipo_documento {
            TipoDocumento::Texto => {
                if let Element::RedisString(s) = nuevo {
                    self.contenido = Element::RedisString(s.clone());
                } else {
                    eprintln!(
                        "[WARN] Se esperaba RedisString para documento de tipo TEXTO, pero se recibió: {:?}",
                        nuevo
                    );
                }
            }
            TipoDocumento::Planilla => {
                if let Element::List(lista) = nuevo {
                    self.contenido = Element::List(lista.clone());
                } else {
                    eprintln!(
                        "[WARN] Se esperaba List para documento de tipo PLANILLA, pero se recibió: {:?}",
                        nuevo
                    );
                }
            }
        }
        self.ultima_actualizacion = SystemTime::now();
    }

    /// Agrega un usuario al conjunto de usuarios conectados.
    pub fn agregar_usuario(&mut self, usuario: &str) {
        self.usuarios.insert(usuario.to_string());
        self.ultima_actualizacion = SystemTime::now();
    }

    /// Indica si el contenido es una planilla (una lista anidada).
    pub fn es_planilla(&self) -> bool {
        matches!(self.contenido, Element::List(_))
    }

    /// Devuelve el contenido actual del documento como string legible.
    pub fn obtener_contenido_como_string(&self) -> String {
        match &self.contenido {
            Element::RedisString(s) => s.clone(),
            Element::List(_) => {
                Self::formatear_contenido_compacto(&self.contenido)
                    .unwrap_or_else(|| "<contenido_vacio_o_invalido>".to_string())
            }
            _ => "<contenido_no_soportado>".to_string(),
        }
    }

    fn formatear_contenido_compacto(planilla: &Element) -> Option<String> {
        if let Element::List(filas) = planilla {
            let mut partes = vec![];

            for (fila_idx, fila) in filas.iter().enumerate() {
                if let Element::List(celdas) = fila {
                    for (col_idx, celda) in celdas.iter().enumerate() {
                        if let Element::RedisString(s) = celda {
                            if !s.is_empty() {
                                let texto_escapado = s.replace('"', "\\\"");
                                partes.push(format!("{fila_idx}:{col_idx}\"{}\"", texto_escapado));

                            }
                        }
                    }
                }
            }

            Some(partes.join(","))
        } else {
            None
        }
    }

    pub fn esta_vacio(&self) -> bool {
        match &self.contenido {
            RedisString(s) => s.is_empty(),
            List(l) => {
                for element in l {
                    if let List(fila) = element {
                        for object in fila {
                            if let RedisString(string) = object {
                                if !string.trim().is_empty() {
                                    return false;
                                }
                            }
                        }
                    }
                }

                true
            }
            _ => true,
        }
    }

    /// Devuelve la lista de usuarios conectados como vector de strings.
    pub fn obtener_usuarios_como_lista(&self) -> Vec<String> {
        let mut usuarios: Vec<String> = self.usuarios.iter().cloned().collect();
        usuarios.sort(); // opcional: mantener orden al enviar STATE
        usuarios
    }

    pub fn actualizar_contenido_parcial(
        &mut self,
        inicio: usize,
        fin: usize,
        nuevo: &str,
    ) -> Result<(), String> {
        match &mut self.contenido {
            Element::RedisString(actual) => {
                actualizar_string(actual, &self.nombre, inicio, fin, nuevo);
                self.ultima_actualizacion = SystemTime::now();
                Ok(())
            }
            Element::List(primary_list) => {
                actualizar_lista(primary_list, &self.nombre, inicio, fin, nuevo);
                self.ultima_actualizacion = SystemTime::now();
                Ok(())
            }
            other => {
                let msg = format!(
                    "[ADVERTENCIA] Tipo de contenido no soportado en '{}': {:?}",
                    self.nombre, other
                );
                eprintln!("{}", msg);
                Err(msg)
            }
        }
    }
}

/// Actualiza una cadena de texto en un documento, reemplazando o agregando contenido.
pub fn actualizar_string(actual: &mut String, canal: &str, inicio: usize, fin: usize, nuevo: &str) {
    if inicio >= actual.len() {
        actual.push_str(nuevo);
        println!("[DEBUG] 📌 Append al final del RedisString");
    } else if inicio <= actual.len() && fin <= actual.len() && inicio <= fin {
        actual.replace_range(inicio..fin, nuevo);
        println!(
            "[DEBUG] ✏ Modificación en RedisString: {}..{} => '{}'",
            inicio, fin, nuevo
        );
    } else {
        eprintln!(
            "[ADVERTENCIA] Rango inválido en RedisString '{}': {}..{}",
            canal, inicio, fin
        );
    }
}

/// Actualiza una lista (planilla) en un documento, reemplazando o agregando celdas.
pub fn actualizar_lista(
    primary_list: &mut Vec<Element>,
    canal: &str,
    inicio: usize,
    fin: usize,
    nuevo: &str,
) {
    if primary_list.len() <= inicio {
        primary_list.resize(inicio + 1, Element::List(vec![]));
    }

    if let Element::List(secondary_list) = &mut primary_list[inicio] {
        if secondary_list.len() <= fin {
            secondary_list.resize(fin + 1, Element::RedisString(String::new()));
        }
        secondary_list[fin] = Element::RedisString(nuevo.to_owned());
        println!(
            "[DEBUG] 🧮 Actualizado List[{}][{}] con '{}'",
            inicio, fin, nuevo
        );
    } else {
        eprintln!(
            "[ADVERTENCIA] Elemento en List[{}] no es una sublista en '{}'",
            inicio, canal
        );
    }
}
