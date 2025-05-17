use std::fs::OpenOptions;
use common::{errors};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::io::Write;
pub enum Event{
    Information(String),
    ErrorEvent(String),
    Kill

}

pub struct ServerLogger{
    buffer : Vec<Event>,
    receiver: Receiver<Event>,
    sender: Sender<Event>,
    log_file: String,
    log_amount_to_flush: usize,
}

impl ServerLogger{
    pub fn new(log_file: String,log_amount_to_flush: usize) -> ServerLogger{
        let (sender,receiver): (Sender<Event>,Receiver<Event>) = channel();
        let buffer : Vec<Event> = Vec::new();
        ServerLogger{buffer,receiver,sender,log_file,log_amount_to_flush}
    }

    pub fn get_sender(&self) -> Sender<Event>{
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
        while let Some(event) = self.buffer.pop(){
            match event {
                Event::Information(msg) => {
                    match writeln!(file,"{}",format!("[INFO] {}", msg)){
                        Ok(_) => (),
                        Err(_) =>  return Err(errors::Error::CouldntWriteFile)
                    }
                }
                Event::ErrorEvent(msg) => {
                    match writeln!(file,"{}",format!("[ERROR] {}", msg)){
                        Ok(_) => (),
                        Err(_) =>  return Err(errors::Error::CouldntWriteFile)
                    }
                }
                Event::Kill => {}
            }
        }
        Ok(())
    }
    pub fn listen(&mut self){
        loop{
            let event = match self.receiver.recv(){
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
            match event{
                Event::Kill => break,
                _=> {
                    self.buffer.push(event);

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
    use common::element::Element;
    use crate::server_logger::Event::{Information, Kill};
    use super::*;
    #[test]
    fn test_server_logger_information(){
        use std::thread;
        use std::path::Path;
        let path = Path::new("/tmp/test_server_logger.log");
        if path.exists(){
            fs::remove_file("/tmp/test_server_logger.log").unwrap();
        }
        let mut server_logger = ServerLogger::new("/tmp/test_server_logger.log".to_string(),1);
        let sender = server_logger.get_sender();

        let child = thread::spawn(move || {
            server_logger.listen();
        });
        _ = sender.send(Information("Information Log".to_string()));
        _ = sender.send(Kill);
        child.join().unwrap();



        let mut log_file = File::open("/tmp/test_server_logger.log").unwrap();
        let mut saved_log = String::new();

        log_file.read_to_string(&mut saved_log).unwrap();
        assert_eq!(saved_log, "[INFO] Information Log\n");


    }

    #[test]
    fn test_server_logger_error(){
        use std::thread;
        use std::path::Path;
        let path = Path::new("/tmp/test_server_logger.log");
        if path.exists(){
            fs::remove_file("/tmp/test_server_logger.log").unwrap();
        }
        let mut server_logger = ServerLogger::new("/tmp/test_server_logger.log".to_string(),1);
        let sender = server_logger.get_sender();

        let child = thread::spawn(move || {
            server_logger.listen();
        });
        _ = sender.send(Event::ErrorEvent("Error Log".to_string()));
        _ = sender.send(Kill);
        child.join().unwrap();



        let mut log_file = File::open("/tmp/test_server_logger.log").unwrap();
        let mut saved_log = String::new();

        log_file.read_to_string(&mut saved_log).unwrap();
        assert_eq!(saved_log, "[ERROR] Error Log\n");


    }
}


