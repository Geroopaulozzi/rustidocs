use std::fmt;
use std::fs::OpenOptions;
use common::{element,errors};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::io::Write;
pub enum Operation{
    Insertion( element),
    Deletion( element),
    Get( element),

}
impl fmt::Display for Operation{
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self{
            Operation::Insertion(x) => write!(f, "Insertion({})", x),
            Operation::Deletion(x) => write!(f, "Deletion({})", x),
            Operation::Get(x) => write!(f, "Get({})", x),

        }
    }
}



pub struct ServerLogger{
    buffer : Vec<Operation>,
    receiver: Receiver<Operation>,
    sender: Sender<Operation>,
    log_file: String,

}

impl ServerLogger{
    pub fn new(log_file: String) -> ServerLogger{
        let (sender,receiver): (Sender<Operation>,Receiver<Operation>) = channel();
        let mut buffer : Vec<Operation> = Vec::new();
        ServerLogger{buffer,receiver,sender,log_file}
    }

    pub fn get_sender(&self) -> Sender<Operation>{
        self.sender.clone()
    }

    fn flush_log(&mut self) -> Result<(),errors::Error>{
        let mut file = match OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_file.as_str()){
            Ok(opened_file) => opened_file,
            Err(_) =>  return Err(errors::Error::CouldntOpenFile)
        };
        while let Some(operation) = self.buffer.pop(){
            match writeln!(file,"{}",operation){
                Ok(_) => (),
                Err(_) =>  return Err(errors::Error::CouldntWriteFile)
            }
        }
        Ok(())

    }


    pub fn listen(&mut self){
        loop{
            let operation = match self.receiver.recv(){
                Ok(operation) => operation,
                Err(_) => {
                    let _ = OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&self.log_file)
                        .and_then(|mut f| f.write_all(errors::Error::ReceiverDied.to_string().as_bytes()));
                    break;
                },
            };

            self.buffer.push(operation);

            if self.buffer.len() >= 20{
                match self.flush_log(){
                    Ok(_) => {},
                    Err(error) => {println!("{}", error)}
                }
            }

        }
    }

}

