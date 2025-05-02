//! Cliente CLI para Redis: conecta por TCP y mantiene sesión interactiva

use std::env::args;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use common::element::Element;
use common::serializer::serialize_element;

static CLIENT_ARGS: usize = 3;

fn main() -> Result<(), ()> {
    let argv: Vec<String> = args().collect();
    if argv.len() != CLIENT_ARGS {
        println!("Cantidad de argumentos inválido");
        println!("Uso: {:?} <host> <puerto>", &argv[0]);
        return Err(());
    }
    let address = format!("{}:{}", &argv[1], &argv[2]);
    println!("Conectándome a {}", address);

    client_run(&address, &mut io::stdin())
        .map_err(|e| eprintln!("Error en client_run: {}", e))
        .ok();
    Ok(())
}


/// Convierte una línea de texto (input del usuario) en un `Element::List`
pub fn parse_command(cmd: &str) -> Element {
    let args: Vec<Element> = cmd
        .split_whitespace()
        .map(|part| {
            if let Ok(num) = part.parse::<i64>() {
                Element::Integer(num as i32)
            } else {
                Element::RedisString(part.to_string())
            }
        })
        .collect();
    Element::List(args)
}

fn client_run(address: &str, input: &mut dyn Read) -> std::io::Result<()> {
    let mut socket = TcpStream::connect(address)?;
    let mut reader = BufReader::new(input);
    let mut socket_reader = BufReader::new(socket.try_clone()?);
    let mut line = String::new();

    loop {
        line.clear();
        print!("> ");
        io::stdout().flush()?;
        if reader.read_line(&mut line)? == 0 {
            break; // EOF
        }
        let cmd = line.trim();
        if cmd.eq_ignore_ascii_case("quit") {
            break;
        }

        // Serializar a RESP usando Element
        let req: Element = parse_command(cmd);
        let req_bytes = serialize_element(&req);
        socket.write_all(req_bytes.as_bytes())?;

        // Leer y mostrar respuesta
        let mut resp = String::new();
        socket_reader.read_line(&mut resp)?;
        print!("{}", resp);
    }
    println!("Cerrando cliente. ¡Adiós!");
    Ok(())
}

