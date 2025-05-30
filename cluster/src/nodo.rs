use crate::nodo_info::NodoInfo;

pub struct Nodo {
    pub info: NodoInfo,
    pub replicas: Vec<NodoInfo>,
}

impl Nodo {
    pub fn new(info: NodoInfo) -> Self {
        Nodo {
            info,
            replicas: Vec::new(),
        }
    }

    pub fn agregar_replica(&mut self, replica: NodoInfo) {
        self.replicas.push(replica);
    }
}
