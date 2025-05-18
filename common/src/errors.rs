#[derive(Debug)]
#[allow(dead_code)]
pub enum Error {
    CouldntBeAdded,
    ReceiverDied,
    CouldntOpenFile,
    CouldntWriteFile,
    InvalidTag,
    CouldntReadFile,
    StringCouldntBeParsed,
    PathNotConfigured,
    InvalidPath,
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
        }
    }
}
