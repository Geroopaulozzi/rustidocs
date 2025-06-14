mod handler;

use handler::Microservicio;

fn main() {
    let mut ms = Microservicio::nuevo();
    ms.iniciar();
}
