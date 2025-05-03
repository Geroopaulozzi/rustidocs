//! Cliente CLI para Redis: conecta por TCP y mantiene sesión interactiva

use std::{
    env::args,
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpStream,
    thread,
};
use common::element::Element;
use common::serializer::serialize_element;
use servidor::parser::parse_element;

const CLIENT_ARGS: usize = 3;

fn main() {
    let argv: Vec<String> = args().collect();
    if argv.len() != CLIENT_ARGS {
        eprintln!("Uso: {} <host> <puerto>", argv[0]);
        return;
    }
    let address = format!("{}:{}", argv[1], argv[2]);
    println!("Conectándome a {}", address);

    if let Err(e) = client_run(&address) {
        eprintln!("Error: {}", e);
    }
}

fn client_run(address: &str) -> io::Result<()> {
    let mut socket = TcpStream::connect(address)?;
    let mut stdin = io::stdin().lock();

    // Hilo lector
    {
        let mut sock_reader = socket.try_clone()?;
        thread::spawn(move || {
            let mut buf = [0u8; 512];
            let mut pending = Vec::new();
            while let Ok(n) = sock_reader.read(&mut buf) {
                if n == 0 { break; }
                pending.extend_from_slice(&buf[..n]);
                while let Ok(Some(elem)) = parse_element(&mut pending) {
                    match elem {
                        Element::List(items) => {
                            if let Element::RedisString(cmd) = &items[0] {
                                match cmd.as_str() {
                                    "subscribe" => {
                                        let chan = if let Element::RedisString(c) = &items[1] { c } else { "" };
                                        let cnt  = if let Element::Integer(i)    = &items[2] { *i } else { 0 };
                                        println!("[SUBSCRIBED] '{}' ({} suscriptor{})",
                                            chan, cnt, if cnt==1 {""} else{"es"});
                                    }
                                    "unsubscribe" => {
                                        let chan = if let Element::RedisString(c) = &items[1] { c } else { "" };
                                        let cnt  = if let Element::Integer(i)    = &items[2] { *i } else { 0 };
                                        println!("[UNSUBSCRIBED] '{}' ({} quedan)",
                                            chan, cnt);
                                    }
                                    "message" => {
                                        let chan = if let Element::RedisString(c) = &items[1] { c } else { "" };
                                        let msg  = if let Element::RedisString(m) = &items[2] { m } else { "" };
                                        println!("[PUB] canal '{}': {}", chan, msg);
                                    }
                                    other => println!("[LIST {}] {:?}", other, items),
                                }
                            }
                        }
                        Element::Integer(i) => println!("[INTEGER] {}", i),
                        other               => println!("[OTRO] {:?}", other),
                    }
                }
            }
        });
    }

    // Bucle de servidor
    let mut line = String::new();
    loop {
        line.clear();
        print!("> ");
        io::stdout().flush()?;
        if stdin.read_line(&mut line)? == 0 { break; }
        let input = line.trim();
        if input.eq_ignore_ascii_case("quit") { break; }

        let mut parts = input.splitn(3, ' ');
        let cmd_name = parts.next().unwrap().to_string();
        let elem_list = if cmd_name.eq_ignore_ascii_case("PUBLISH") {
            let chan = parts.next().unwrap_or("").to_string();
            let msg  = parts.next().unwrap_or("").to_string();
            vec![
                Element::RedisString(cmd_name),
                Element::RedisString(chan),
                Element::RedisString(msg),
            ]
        } else {
            input
                .split_whitespace()
                .map(|p| {
                    if let Ok(n) = p.parse::<i64>() {
                        Element::Integer(n as i32)
                    } else {
                        Element::RedisString(p.to_string())
                    }
                })
                .collect()
        };

        let req = Element::List(elem_list);
        let bytes = serialize_element(&req);
        socket.write_all(bytes.as_bytes())?;
    }

    println!("Cerrando cliente. ¡Adiós!");
    Ok(())
}
