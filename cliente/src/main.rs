//! Cliente CLI para Redis: conecta por TCP 

use std::{
    env::args,
    io::{self, Read, BufRead, Write},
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
    println!("Conectándo a {}", address);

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
                    if let Element::List(items) = elem {
                        if let Element::RedisString(cmd) = &items[0] {
                            let cmd_lc = cmd.to_lowercase();
                            match cmd_lc.as_str() {
                                "subscribe" => {
                                    let chan = extract_str(&items, 1);
                                    let cnt  = extract_int(&items, 2);
                                    println!(
                                        "[SUBSCRIBED] '{}' ({} suscriptor{})",
                                        chan, cnt, if cnt == 1 { "" } else { "es" }
                                    );
                                }
                                "unsubscribe" => {
                                    let chan = extract_str(&items, 1);
                                    let cnt  = extract_int(&items, 2);
                                    println!("[UNSUBSCRIBED] '{}' ({} quedan)", chan, cnt);
                                }
                                "psubscribe" => {
                                    let pat = extract_str(&items, 1);
                                    let cnt = extract_int(&items, 2);
                                    println!(
                                        "[PSUBSCRIBED] '{}' ({} patron{})",
                                        pat,
                                        cnt,
                                        if cnt == 1 { "" } else { "es" }
                                    );
                                }
                                "punsubscribe" => {
                                    let pat = extract_str(&items, 1);
                                    let cnt = extract_int(&items, 2);
                                    println!("[PUNSUBSCRIBED] '{}' ({} quedan)", pat, cnt);
                                }
                                "message" => {
                                    let chan = extract_str(&items, 1);
                                    let msg  = extract_str(&items, 2);
                                    println!("[PUB] canal '{}': {}", chan, msg);
                                }
                                other => {
                                    println!("[IGNORADO {}] {:?}", other, items);
                                }
                            }
                        }
                    } else if let Element::Integer(i) = elem {
                        println!("[INTEGER] {}", i);
                    } else {
                        println!("[OTRO] {:?}", elem);
                    }
                }
            }
        });
    }

    // Bucle de entrada
    let mut line = String::new();
    loop {
        line.clear();
        print!("> ");
        io::stdout().flush()?;
        if stdin.read_line(&mut line)? == 0 { break; }
        let input = line.trim();
        if input.eq_ignore_ascii_case("quit") { break; }

        let elem = if input.to_uppercase().starts_with("PUBLISH ") {
            let mut parts = input.splitn(3, ' ');
            let cmd  = parts.next().unwrap().to_string();
            let chan = parts.next().unwrap_or("").to_string();
            let msg  = parts.next().unwrap_or("").to_string();
            Element::List(vec![
                Element::RedisString(cmd),
                Element::RedisString(chan),
                Element::RedisString(msg),
            ])
        } else {
            let args = input
                .split_whitespace()
                .map(|p| {
                    if let Ok(n) = p.parse::<i64>() {
                        Element::Integer(n as i32)
                    } else {
                        Element::RedisString(p.to_string())
                    }
                })
                .collect();
            Element::List(args)
        };

        let bytes = serialize_element(&elem);
        socket.write_all(bytes.as_bytes())?;
    }

    println!("Cerrando cliente. ¡Adiós!");
    Ok(())
}

fn extract_str(items: &[Element], pos: usize) -> &str {
    if let Some(Element::RedisString(s)) = items.get(pos) {
        s
    } else {
        ""
    }
}
fn extract_int(items: &[Element], pos: usize) -> i32 {
    if let Some(Element::Integer(i)) = items.get(pos) {
        *i
    } else {
        0
    }
}
