use crate::cluster::nodo_info::NodoInfo;
use common::errors::Error;
use common::errors::Error::{CouldntReadFile, CouldntWriteFile, StringCouldntBeParsed};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodoMetadata {
    pub self_info: NodoInfo,
    pub tabla_nodos: HashMap<String, NodoInfo>,
    pub current_epoch: u64,
    pub last_vote_epoch: u64,
}

impl NodoMetadata {
    pub fn dump(&self, file: &mut File) -> Result<(), Error> {
        let self_bytes = self.self_info.to_bytes();
        file.write(&(self_bytes.len() as u32).to_le_bytes())
            .map_err(|_| CouldntWriteFile)?;
        file.write(&self_bytes).map_err(|_| CouldntWriteFile)?;

        let count = self.tabla_nodos.len() as u32;
        file.write(&count.to_le_bytes())
            .map_err(|_| CouldntWriteFile)?;

        for info in self.tabla_nodos.values() {
            let info_bytes = info.to_bytes();
            file.write(&(info_bytes.len() as u32).to_le_bytes())
                .map_err(|_| CouldntWriteFile)?;
            file.write(&info_bytes).map_err(|_| CouldntWriteFile)?;
        }

        file.write(&self.current_epoch.to_le_bytes())
            .map_err(|_| CouldntWriteFile)?;
        file.write(&self.last_vote_epoch.to_le_bytes())
            .map_err(|_| CouldntWriteFile)?;

        Ok(())
    }

    pub fn load(file: &mut File) -> Result<NodoMetadata, Error> {
        let mut len_buf = [0u8; 4];
        file.read_exact(&mut len_buf).map_err(|_| CouldntReadFile)?;
        let self_len = u32::from_le_bytes(len_buf) as usize;
        let mut self_bytes = vec![0u8; self_len];
        file.read_exact(&mut self_bytes)
            .map_err(|_| CouldntReadFile)?;
        let (self_info, _) =
            NodoInfo::from_bytes(&self_bytes).map_err(|_| StringCouldntBeParsed)?;

        file.read_exact(&mut len_buf).map_err(|_| CouldntReadFile)?;
        let count = u32::from_le_bytes(len_buf);

        let mut tabla_nodos = HashMap::new();
        for _ in 0..count {
            file.read_exact(&mut len_buf).map_err(|_| CouldntReadFile)?;
            let node_len = u32::from_le_bytes(len_buf) as usize;
            let mut node_bytes = vec![0u8; node_len];
            file.read_exact(&mut node_bytes)
                .map_err(|_| CouldntReadFile)?;
            let (info, _) = NodoInfo::from_bytes(&node_bytes).map_err(|_| StringCouldntBeParsed)?;
            tabla_nodos.insert(info.id.clone(), info);
        }

        let mut buf64 = [0u8; 8];
        file.read_exact(&mut buf64).map_err(|_| CouldntReadFile)?;
        let current_epoch = u64::from_le_bytes(buf64);

        file.read_exact(&mut buf64).map_err(|_| CouldntReadFile)?;
        let last_vote_epoch = u64::from_le_bytes(buf64);

        Ok(NodoMetadata {
            self_info,
            tabla_nodos,
            current_epoch,
            last_vote_epoch,
        })
    }
}
