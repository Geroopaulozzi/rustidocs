use std::fs;
mod llm_microservice;
use llm_microservice::LlmMicroservice;

fn main() {
    // Leer la clave de la API desde el archivo llm.conf
    let api_key = fs::read_to_string("llm.conf")
        .expect(" No se pudo leer el archivo 'llm.conf'")
        .trim()
        .to_string();

    if api_key.is_empty() {
        eprintln!("La API key está vacía. Verificá 'llm.conf'");
        std::process::exit(1);
    }
    
    // Crear el microservicio con 8 hilos, log en ./llm.log, sin modo verbose
    let mut servicio = LlmMicroservice::new(
        api_key,
        Some(8),
        "llm.log".to_string(),
        false
    );

    // Iniciar conexión con nodos y suscripción a canal LLM
    if let Err(e) = servicio.iniciar() {
        eprintln!("Error al iniciar el microservicio: {:?}", e);
        std::process::exit(1);
    }

    println!("[LLM] Microservicio escuchando el canal 'LLM'...");

    // Mantener vivo el proceso principal
    loop {
        std::thread::park(); // pausa indefinida sin consumir CPU
    }
}
