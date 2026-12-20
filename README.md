# RustiDocs: a Redis Cluster built from scratch in Rust

A distributed Redis Cluster implemented from scratch in Rust. It powers a real-time collaborative editor for text documents and spreadsheets.

**Course:** Taller de Programación I, FIUBA (University of Buenos Aires), 2025. **Team of 4:** Rodrigo Rotondo, Alejo Gómez, Tania Friedenberger, and Gerónimo Paulozzi.

## Highlights
- **Cluster:** slot-based sharding (CRC16, 16384 slots), master–replica replication, failure detection with automatic replica promotion, and a gossip protocol (`MEET`, `PING`, `PONG`, `FAIL`).
- **Persistence:** periodic snapshots to disk.
- **Pub/Sub:** used to broadcast document edits in real time.
- **Desktop client:** built with `egui`, to create, open, and co-edit documents.
- **Microservices:**
    - A control service that tracks active documents and persists them.
    - An LLM service that answers natural-language prompts inside a document.
- **Security:** encrypted client–server communication.
- Written in Rust with no external Redis dependency, enforcing `clippy` and `rustfmt`.

## My part
I contributed across the whole system: the cluster server, the shared protocol and encryption layer (`common`), the `egui` client app, and the control microservice.

> API keys and private keys that were committed during development have been removed from this repository's history. To run the LLM service, put your own Gemini API key in `llm.conf`.

---

*Original documentation (Spanish) below.*

# 🦀 Taller de Programación - camel\_case

## Integrantes

* Rodrigo Rotondo
* Alejo Gomez
* Tania Friedenberger
* Gerónimo Paulozzi

-----

## Descripción del Proyecto

Este proyecto, llamado **RustiDocs**, es una versión distribuida de Redis Cluster desarrollada desde cero en Rust. Su objetivo es replicar el comportamiento de Redis Cluster y permitir la edición colaborativa de documentos en tiempo real a través de una interfaz gráfica. El sistema cuenta con soporte para Pub/Sub, comandos RESP, tolerancia a fallos y replicación automática.

### Componentes Clave

* **Cluster Distribuido**:

  * Particionado por slots CRC16 (0-16383).
  * Replicación maestro-réplica.
  * Detección de fallos y promoción automática de réplicas.
  * Comunicación entre nodos mediante mensajes (`MEET`, `PING`, `PONG`, `FAIL`, etc.).
  * Persistencia automática en archivos `.bkp`.

* **Cliente Gráfico (`egui`)**:

  * Crea, abre y edita documentos de forma colaborativa.
  * Permite enviar y recibir mensajes a través de Pub/Sub.
  * Interactúa con el cluster como un cliente Redis tradicional (`GET`, `SET`, `PUBLISH`).

* **Microservicio de Control**:

  * Se conecta automáticamente a los nodos maestro.
  * Se suscribe a canales de control y documentos.
  * Responde a eventos (`NUEVO`, `JOIN`, `EDIT`, `LEAVE`).
  * Persiste los documentos activos de forma periódica.

* **Microservicio LLM**:

  * Procesa prompts en lenguaje natural recibidos por Pub/Sub.
  * Consulta un modelo de lenguaje externo (API).
  * Publica las respuestas en el documento correspondiente.

-----

## Requisitos

Para ejecutar el proyecto, necesitarás tener instalados los siguientes componentes:

* **Docker** y **Docker Compose**
* **Rust**
* **GNU Make**

-----

## Instrucciones de Uso

Existen dos modalidades para ejecutar el proyecto: con Docker o de forma local.

# 🦀 Taller de Programación - camel\_case

## Integrantes

* Rodrigo Rotondo
* Alejo Gomez
* Tania Friedenberger
* Gerónimo Paulozzi

-----

## Descripción del Proyecto

Este proyecto, llamado **RustiDocs**, es una versión distribuida de Redis Cluster desarrollada desde cero en Rust. Su objetivo es replicar el comportamiento de Redis Cluster y permitir la edición colaborativa de documentos en tiempo real a través de una interfaz gráfica. El sistema cuenta con soporte para Pub/Sub, comandos RESP, tolerancia a fallos y replicación automática.

### Componentes Clave

* **Cluster Distribuido**:

  * Particionado por slots CRC16 (0-16383).
  * Replicación maestro-réplica.
  * Detección de fallos y promoción automática de réplicas.
  * Comunicación entre nodos mediante mensajes (`MEET`, `PING`, `PONG`, `FAIL`, etc.).
  * Persistencia automática en archivos `.bkp`.

* **Cliente Gráfico (`egui`)**:

  * Crea, abre y edita documentos de forma colaborativa.
  * Permite enviar y recibir mensajes a través de Pub/Sub.
  * Interactúa con el cluster como un cliente Redis tradicional (`GET`, `SET`, `PUBLISH`).

* **Microservicio de Control**:

  * Se conecta automáticamente a los nodos maestro.
  * Se suscribe a canales de control y documentos.
  * Responde a eventos (`NUEVO`, `JOIN`, `EDIT`, `LEAVE`).
  * Persiste los documentos activos de forma periódica.

* **Microservicio LLM**:

  * Procesa prompts en lenguaje natural recibidos por Pub/Sub.
  * Consulta un modelo de lenguaje externo (API).
  * Publica las respuestas en el documento correspondiente.

-----

## Requisitos

Para ejecutar el proyecto, necesitarás tener instalados los siguientes componentes:

* **Docker** y **Docker Compose**
* **Rust**
* **GNU Make**

-----

## Instrucciones de Uso

Existen dos modalidades para ejecutar el proyecto: con Docker o de forma local.

### Modalidad 1: 🐳 Ejecución con Docker


#### Compilación de Binarios

Para compilar los binarios dentro del entorno Dockerizado:

```sh
make build
```

#### Gestión del Entorno

* **Levantar el entorno completo** (nodos, microservicios, cliente):
  ```sh
  make up
  ```
* **Ver los logs** de los servicios en tiempo real:
  ```sh
  make logs
  ```
* **Reiniciar el entorno** completo:
  ```sh
  make restart
  ```
* **Limpiar por completo** (contenedores, volúmenes, imágenes, backups):
  ```sh
  make clean
  ```

### Modalidad 2: 🔧 Ejecución local (sin Docker)

#### Compilación de Binarios

Primero, compila los binarios con Cargo:

```sh
cargo build
```

#### Cómo Ejecutar los Servicios

1.  **Levantar el cluster**:

    ```sh
    ./levantar_cluster.sh
    ```

    Este script inicia múltiples nodos Redis, cargando su configuración o un backup si existe. Para que el `cluster_manager` asigne los slots y configure las réplicas, añade el parámetro `--manager`:

    ```sh
    ./levantar_cluster.sh --manager
    ```

2.  **Levantar el microservicio de control**:

    ```sh
    cargo run --bin microservicio
    ```

3.  **Levantar el microservicio LLM**:

    ```sh
    cargo run --bin llm
    ```

4.  **Levantar la aplicación gráfica**:

    ```sh
    cargo run -p app
    ```

-----

## Cómo Testear

Para ejecutar las pruebas del proyecto:

```sh
cargo test
```
