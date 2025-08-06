# Etapa 1: Compilación
FROM rustlang/rust:nightly AS builder

WORKDIR /app_docker

RUN echo '[workspace]\nmembers = ["servidor", "common", "LLM"]\nresolver = "3"' > Cargo.toml

COPY Cargo.lock ./
COPY servidor/Cargo.toml ./servidor/
COPY common/Cargo.toml ./common/
COPY LLM/Cargo.toml ./LLM/
RUN mkdir -p servidor/src common/src LLM/src

RUN cargo build --release || true

COPY servidor ./servidor
COPY common ./common
COPY LLM ./LLM

WORKDIR /app_docker/LLM
RUN cargo build --release --bin llm

# Etapa 2:
FROM debian:bookworm-slim

RUN apt-get update && \
    apt-get install -y libssl3 ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app_docker
ENV EN_DOCKER=1

COPY --from=builder /app_docker/target/release/llm ./llm
COPY llm.conf ./llm.conf

CMD ["./llm"]
