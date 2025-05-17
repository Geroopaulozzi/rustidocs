pub enum Error {
    CouldntBeAdded,
    ReceiverDied,
    CouldntOpenFile,
    CouldntWriteFile,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Error::CouldntBeAdded => writeln!(f, "Element could not be added to redis."),
            Error::ReceiverDied => writeln!(f, "The receiver died of dysentery"),
            Error::CouldntOpenFile => writeln!(f, "Could not open file"),
            Error::CouldntWriteFile => writeln!(f, "Could not write to file"),
        }
    }
}
