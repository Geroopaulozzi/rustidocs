# Etapa 1: Compilación
FROM rustlang/rust:nightly AS builder

WORKDIR /app_docker

# Configurar workspace para cachear dependencias
RUN echo '[workspace]\nmembers = ["servidor", "common", "LLM"]\nresolver = "3"' > Cargo.toml

COPY Cargo.lock ./
COPY servidor/Cargo.toml ./servidor/
COPY common/Cargo.toml ./common/
COPY LLM/Cargo.toml ./LLM/
RUN mkdir -p servidor/src common/src LLM/src

# Compilación parcial para cachear dependencias
RUN cargo build --release || true

# Copiar el resto del código fuente
COPY servidor ./servidor
COPY common ./common
COPY LLM ./LLM

# Compilar el binario
WORKDIR /app_docker/LLM
RUN cargo build --release --bin llm

# Etapa 2: Imagen final liviana
FROM debian:bookworm-slim

# 👇 Instalar solo lo necesario para que el binario funcione
RUN apt-get update && \
    apt-get install -y libssl3 ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app_docker
ENV EN_DOCKER=1

# Copiar binario compilado
COPY --from=builder /app_docker/target/release/llm ./llm
COPY llm.conf ./llm.conf

CMD ["./llm"]
