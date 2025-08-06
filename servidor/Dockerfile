# Etapa 1:
FROM rustlang/rust:nightly AS builder

WORKDIR /app_docker

RUN echo '[workspace]\nmembers = ["common", "servidor"]\nresolver = "3"' > Cargo.toml

COPY Cargo.lock ./

COPY servidor/Cargo.toml servidor/
COPY common/Cargo.toml common/

RUN mkdir -p servidor/src common/src

RUN cargo build --release || true

COPY . .

WORKDIR /app_docker/servidor
RUN cargo install --path . --bin nodo_main --root /app_docker/bin

# Etapa 2: Imagen
FROM debian:bookworm

WORKDIR /app_docker

COPY --from=builder /app_docker/bin/bin/nodo_main ./nodo_main

CMD ["./nodo_main"]
