mod handler;
mod llm_microservice;

use handler::Microservicio;

fn main() {
    let mut ms = Microservicio::nuevo();
    if let Err(e) = ms.iniciar() {
        eprintln!("[ERROR] Falló al iniciar microservicio: {}", e);
        return;
    }

    println!("[INFO] Microservicio iniciado correctamente. Esperando mensajes...");

    // Mantiene vivo el proceso principal para que los hilos corran.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(60));
    }
}
