use servidor::infrastructure::Infrastructure;
use crate::nodo_info::NodoInfo;

use common::element::Element;

pub struct Nodo {
    pub info: NodoInfo,
    pub replicas: Vec<NodoInfo>,
    pub db: Infrastructure,
    pub slots: Vec<u16>,
}

impl Nodo {
    pub fn new(info: NodoInfo) -> Self {
        Nodo {
            info,
            replicas: Vec::new(),
            db: Infrastructure::new(),
            slots: Vec::new(),
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }

    pub fn set_slots(&mut self, slots: Vec<u16>) {
        self.slots = slots;
    }

    pub fn manejar_comando(&mut self, clave: &str, comando: &str, valor: Option<String>) -> String {
        match comando {
            "GET" => {
                if let Some(elem) = self.db.get(clave) {
                    format!("{}", elem.to_string())
                } else {
                    "(nil)".to_string()
                }
            }
            "SET" => {
                if let Some(v) = valor {
                    self.db.insert(clave.to_string(), Element::Bulk(v));
                    "OK".to_string()
                } else {
                    "ERR missing value".to_string()
                }
            }
            _ => "ERR unknown command".to_string(),
        }
    }
}