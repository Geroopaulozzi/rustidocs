use common::{element::Element, errors};
use std::fmt;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::mpsc::{Receiver, Sender, channel};
pub enum Operation {
    Insertion(Element),
    Deletion(Element),
    Get(Element),
    Kill,
}
impl fmt::Display for Operation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Operation::Insertion(x) => write!(f, "Insertion({})", x),
            Operation::Deletion(x) => write!(f, "Deletion({})", x),
            Operation::Get(x) => write!(f, "Get({})", x),
            Operation::Kill => write!(f, "Kill Logger"),
        }
    }
}
pub struct ServerLogger {
    buffer: Vec<Operation>,
    receiver: Receiver<Operation>,
    sender: Sender<Operation>,
    log_file: String,
    log_amount_to_flush: usize,
}

impl ServerLogger {
    pub fn new(log_file: String, log_amount_to_flush: usize) -> ServerLogger {
        let (sender, receiver): (Sender<Operation>, Receiver<Operation>) = channel();
        let buffer: Vec<Operation> = Vec::new();
        ServerLogger {
            buffer,
            receiver,
            sender,
            log_file,
            log_amount_to_flush,
        }
    }

    pub fn get_sender(&self) -> Sender<Operation> {
        self.sender.clone()
    }

    fn flush_log(&mut self) -> Result<(), errors::Error> {
        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_file.as_str())
        {
            Ok(opened_file) => opened_file,
            Err(_) => return Err(errors::Error::CouldntOpenFile),
        };
        while let Some(operation) = self.buffer.pop() {
            match writeln!(file, "{}", operation) {
                Ok(_) => (),
                Err(_) => return Err(errors::Error::CouldntWriteFile),
            }
        }
        Ok(())
    }
    pub fn listen(&mut self) {
        loop {
            let operation = match self.receiver.recv() {
                Ok(operation) => operation,
                Err(_) => {
                    let _ = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&self.log_file)
                        .and_then(|mut f| {
                            f.write_all(errors::Error::ReceiverDied.to_string().as_bytes())
                        });
                    break;
                }
            };
            match operation {
                Operation::Kill => break,
                _ => {
                    self.buffer.push(operation);

                    if self.buffer.len() >= self.log_amount_to_flush {
                        match self.flush_log() {
                            Ok(_) => {}
                            Err(error) => {
                                println!("{}", error)
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::element::Element;
    use std::fs;
    use std::fs::File;
    use std::io::Read;
    #[test]
    fn test_server_logger() {
        use std::thread;
        fs::remove_file("logs.txt").unwrap();
        let mut server_logger = ServerLogger::new("logs.txt".to_string(), 3);
        let sender = server_logger.get_sender();

        let element1 = Element::RedisString("element1".to_string());
        let element2 = Element::Integer(32);
        let element3 = Element::List(vec![element1.clone(), element2.clone()]);

        let operation1 = Operation::Insertion(element1.clone());
        let operation2 = Operation::Deletion(element2.clone());
        let operation3 = Operation::Get(element3.clone());
        let child = thread::spawn(move || {
            server_logger.listen();
        });
        sender.send(operation1).unwrap();
        sender.send(operation2).unwrap();
        sender.send(operation3).unwrap();
        sender.send(Operation::Kill).unwrap();
        child.join().unwrap();

        let mut log_file = File::open("logs.txt").unwrap();
        let mut saved_log = String::new();

        log_file.read_to_string(&mut saved_log).unwrap();
        assert_eq!(
            saved_log,
            "Get([element1, 32])\nDeletion(32)\nInsertion(element1)\n".to_string()
        );
    }
}
