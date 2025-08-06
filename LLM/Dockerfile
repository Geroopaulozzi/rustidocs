# Etapa 1: Compilación
FROM rustlang/rust:nightly AS builder

WORKDIR /app_docker

RUN echo '[workspace]\nmembers = ["servidor", "common", "LLM"]\nresolver = "3"' > Cargo.toml

COPY Cargo.lock ./
COPY servidor/Cargo.toml ./servidor/
COPY common/Cargo.toml ./common/
COPY LLM/Cargo.toml ./LLM/

RUN mkdir -p servidor/src common/src LLM/src

COPY servidor ./servidor
COPY common ./common
COPY LLM ./LLM

WORKDIR /app_docker/LLM
RUN cargo install --path . --bin llm --root /app_docker/bin

# Etapa 2: Imagen final
FROM debian:bullseye-slim

WORKDIR /app_docker
ENV EN_DOCKER=1

COPY --from=builder /app_docker/bin/bin/llm ./llm
COPY llm.conf ./llm.conf

CMD ["./llm"]
