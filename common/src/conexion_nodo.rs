use crate::errors::Error;
use std::net::TcpStream;

/// Representa una conexión TCP a un nodo del cluster Redis.
pub struct ConexionNodo {
    /// ID del nodo (ip:puerto).
    pub id: String,

    /// Dirección del nodo (ip:puerto).
    pub direccion: String,

    /// Stream TCP para comandos (GET, SET, etc.).
    pub stream_comandos: Option<TcpStream>,

    /// Stream TCP para Pub/Sub (SUBSCRIBE, PUBLISH, etc.).
    pub stream_pubsub: Option<TcpStream>,
}

impl ConexionNodo {
    pub fn nuevo(direccion: &str) -> Result<Self, Error> {
        let stream_comandos = TcpStream::connect(direccion).map_err(|_e| Error::ConnectionLost)?;
        let stream_pubsub = TcpStream::connect(direccion).map_err(|_e| Error::ConnectionLost)?;

        Ok(Self {
            id: direccion.to_string(),
            direccion: direccion.to_string(),
            stream_comandos: Some(stream_comandos),
            stream_pubsub: Some(stream_pubsub),
        })
    }

    /// Intenta reconectar el stream de comandos.
    pub fn reconectar_comandos(&mut self) -> std::io::Result<()> {
        let new_stream = TcpStream::connect(&self.direccion)?;
        self.stream_comandos = Some(new_stream);
        Ok(())
    }

    pub fn obtener_stream_comandos(&mut self) -> Result<&mut TcpStream, String> {
        self.stream_comandos
            .as_mut()
            .ok_or_else(|| "Stream de comandos no disponible".to_string())
    }

    pub fn obtener_stream_pubsub(&mut self) -> Result<&mut TcpStream, String> {
        self.stream_pubsub
            .as_mut()
            .ok_or_else(|| "Stream de pubsub no disponible".to_string())
    }

    /// Intenta reconectar el stream de pubsub.
    pub fn reconectar_pubsub(&mut self) -> std::io::Result<()> {
        let new_stream = TcpStream::connect(&self.direccion)?;
        self.stream_pubsub = Some(new_stream);
        Ok(())
    }

    /// Permite verificar si el stream de comandos está activo.
    pub fn esta_activo(&self) -> bool {
        self.stream_comandos.is_some()
    }
}
