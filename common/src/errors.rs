//! Módulo de errores personalizados utilizados en operaciones del servidor,
//! como escritura de logs o comunicación entre hilos.

/// Enum de errores posibles que pueden surgir durante operaciones internas del servidor.
#[derive(Debug)]
#[allow(dead_code)]
pub enum Error {
    /// No se pudo agregar un elemento a Redis (u otra estructura interna).
    CouldntBeAdded,

    /// El canal receptor murió inesperadamente.
    ReceiverDied,

    /// No se pudo abrir el archivo especificado.
    CouldntOpenFile,

    /// No se pudo escribir al archivo especificado.
    CouldntWriteFile,
    InvalidTag,
    CouldntReadFile,
    StringCouldntBeParsed,
    PathNotConfigured,
    InvalidPath,
    UserAlreadyInUse,
    HashFailed,
    UserNotFound,
    MalformedHash,
    IncorrectPassword,
    BadHandshakeFormat,
    CouldNotLockNode,
    ConnectionLost,
    ConnectionClosed,
    NotAuthenticated,
    InvalidCredentials,
    DecryptFailed,
    EncryptFailed,
    CouldNotCreateCryptoEncoder,
    ThreadLaunchFailed,
    LockPoisoned,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Error::CouldntBeAdded => writeln!(f, "Element could not be added to redis."),
            Error::ReceiverDied => writeln!(f, "The receiver died of dysentery"),
            Error::CouldntOpenFile => writeln!(f, "Could not open file"),
            Error::CouldntWriteFile => writeln!(f, "Could not write to file"),
            Error::CouldntReadFile => writeln!(f, "Could not read file"),
            Error::InvalidTag => writeln!(f, "Invalid tag"),
            Error::StringCouldntBeParsed => writeln!(f, "String could not be parsed"),
            Error::PathNotConfigured => writeln!(f, "Path not configured"),
            Error::InvalidPath => writeln!(f, "Invalid path"),
            Error::UserAlreadyInUse => writeln!(f, "User is already in use"),
            Error::HashFailed => writeln!(f, "Password could not be hashed"),
            Error::UserNotFound => writeln!(f, "User not found"),
            Error::MalformedHash => writeln!(f, "Hash was malformed"),
            Error::IncorrectPassword => writeln!(f, "Incorrect password"),
            Error::BadHandshakeFormat => writeln!(f, "Incorrect handshake format"),
            Error::CouldNotLockNode => writeln!(f, "Could not acquire lock for node"),
            Error::ConnectionLost => writeln!(f, "Connection lost"),
            Error::ConnectionClosed => writeln!(f, "Connection closed"),
            Error::NotAuthenticated => writeln!(f, "User is not authenticated"),
            Error::InvalidCredentials => writeln!(f, "Invalid credentials"),
            Error::ThreadLaunchFailed => writeln!(f, "Failed to launch thread"),
            Error::LockPoisoned => writeln!(f, "Lock Poisoned"),
            Error::DecryptFailed => writeln!(f, "Failed to decrypt data"),
            Error::EncryptFailed => writeln!(f, "Failed to encrypt data"),
            Error::CouldNotCreateCryptoEncoder => writeln!(f, "Could not create crypto encoder"),
        }
    }
}
