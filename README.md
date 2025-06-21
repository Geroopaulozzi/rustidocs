# Taller de Programación - camel_case

## Integrantes

- Rodrigo Rotondo  
- Alejo Gomez  
- Tania Friedenberger  
- Gerónimo Paulozzi  

---

## Descripción del Proyecto

Este proyecto implementa un servidor y cliente Redis simplificado en Rust, compatible con una parte del protocolo RESP (Redis Serialization Protocol), incluyendo soporte para:

- **Strings:** `SET`, `GET`, `DEL`, `GETSET`, `STRLEN`, `MGET`, `MSET`, `PING`
- **Listas:** `LPUSH`, `LPOP`, `LRANGE`
- **Conjuntos:** `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SUNION`, `SINTER`, `SDIFF`, `SPOP`
- **Pub/Sub:** `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`, `PSUBSCRIBE`, `PUNSUBSCRIBE`

Incluye además un **cliente gráfico** desarrollado con `egui`, donde se pueden enviar comandos, suscribirse a canales y visualizar mensajes recibidos.

---

## Funcionamiento General

### Servidor (`servidor`)

- Abre un socket TCP y espera conexiones.
- Cada cliente se maneja en un hilo separado.
- El servidor interpreta comandos RESP y los despacha a funciones correspondientes según su tipo.
- Internamente, gestiona una base de datos en memoria (`Infrastructure`) que almacena los datos por clave.
- El módulo `PubSubRegistry` permite gestionar múltiples suscripciones y canales, entregando mensajes a los clientes suscritos a través de canales asíncronos (`mpsc`).
- Soporta múltiples lectores y un único hilo escritor por cliente para evitar condiciones de carrera en el socket.

### Cliente (`cliente`)

- Se conecta a un servidor Redis local o remoto vía TCP.
- Permite enviar comandos manualmente.
- Muestra respuestas del servidor y mensajes de canales suscritos en un panel de log.
- Gestiona los canales Pub/Sub en UI y los actualiza dinámicamente.
- Corre en modo gráfico con `egui`.

---

## Cómo Compilar

```sh
cargo build
```

## Cómo Ejecutar

### Servidor Redis

```sh
version vieja:
cargo run -p servidor -- redis.conf

version actual:
cargo run --bin cluster_main
```

Donde `redis.conf` debe contener al menos las claves:

```txt
port 6381
logfile log.txt
```
### Nodo redis
```cargo run --bin nodo_main -- ./nodos/nodo_0.conf
```

### Cluster manager
```cargo run --bin cluster_manager
```
### Cliente (Interfaz Gráfica)

```sh
cargo run -p cliente
```

Una vez iniciado, ingresar la IP y puerto (`127.0.0.1` y `6381` por defecto) y presionar **Conectar**.

---

## Cómo Testear

```sh
cargo test
```

para levantar cluster : ./levantar_cluster.sh
