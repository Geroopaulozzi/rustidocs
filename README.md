# Taller de Programación - camel_case

## Integrantes

- Rodrigo Rotondo  
- Alejo Gomez  
- Tania Friedenberger  
- Gerónimo Paulozzi  

---

## Descripción del Proyecto

Este proyecto implementa **RustiDocs**, una versión distribuida de Redis Cluster desarrollada desde cero en Rust. El sistema replica el comportamiento de Redis Cluster y permite la edición colaborativa en tiempo real de documentos a través de una interfaz gráfica, con soporte para Pub/Sub, comandos RESP, tolerancia a fallos y replicación automática.

Incluye los siguientes componentes:

- Un **cluster distribuido** con:
  - Particionado por slots CRC16 (0–16383)
  - Replicación maestro-réplica
  - Detección de fallos y promoción automática de réplicas
  - Comunicación entre nodos mediante mensajes `MEET`, `PING`, `PONG`, `FAIL`, `VOTE_FAIL`, `REPLICA_SET`, entre otros
  - Persistencia automática en archivos `.bkp`

- Un **cliente gráfico** desarrollado con `egui` que permite:
  - Crear, abrir y editar documentos colaborativos
  - Enviar y recibir mensajes por Pub/Sub
  - Interactuar con nodos del cluster como en un cliente Redis tradicional (`GET`, `SET`, `PUBLISH`, etc.)

- Un **microservicio de control** que:
  - Se conecta automáticamente a todos los nodos master
  - Se suscribe a los canales de control y documentos
  - Responde a eventos `NUEVO`, `JOIN`, `EDIT`, `LEAVE`
  - Persiste los documentos activos periódicamente

---

## Cómo Compilar

```sh
cargo build
```

## Cómo Ejecutar

### 1. Levantar cluster

```sh
./levantar_cluster.sh
```

Este script lanza múltiples nodos Redis, cargando su configuración o en caso de que haya, desde el backup.

**Si se agrega el parametro --manager:**
```sh
./levantar_cluster.sh --manager
```
Ejecuta automáticamente el cluster_manager, que asigna slots y configura réplicas para cada master.


### 2. Levantar el microservicio

```sh
cargo run --bin microservicio
```
### 3. Levantar el microservicio LLM

```sh
cargo run --bin llm
```

### 4. Levantar la aplicación gráfica

```sh
cargo run -p app
```

---

## Cómo Testear

```sh
cargo test
```

