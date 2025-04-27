//! Cliente CLI para Redis: conecta por TCP y mantiene sesión interactiva

use std::env::args;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;

/// Cantidad de argumentos esperada: binario + host + puerto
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

/// Bucle de cliente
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

        // Serializar a RESP
        let req = build_resp(cmd);
        socket.write_all(req.as_bytes())?;

        // Leer y mostrar respuesta
        let mut resp = String::new();
        socket_reader.read_line(&mut resp)?;
        print!("{}", resp);
    }
    println!("Cerrando cliente. ¡Adiós!");
    Ok(())
}

/// Construye una cadena RESP para un array de bulk strings.
fn build_resp(input: &str) -> String {
    let parts: Vec<&str> = input.split_whitespace().collect();
    let mut resp = format!("*{}\r\n", parts.len());
    for part in parts {
        resp.push_str(&format!("${}\r\n{}\r\n", part.len(), part));
    }
    resp
}
