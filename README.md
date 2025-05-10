# Taller de Programacion camel_case

## Integrantes
Rodrigo Rotondo, Alejo Gomez, Tania Friedenberger, Gerónimo Paulozzi
## Como usar 

A continuacion se detallan los pasos para compilar y ejecutar el programa.

### Compilacion
cargo build
### Como correr
Servidor Redis:
cargo run -p servidor -- redis.conf

Cliente:
cargo run -p cliente -- 127.0.0.1 6381


## Como testear
cargo test