FROM debian:bookworm-slim

# 1. Instalar dependencias para compilar
RUN apt-get update && apt-get install -y \
    curl build-essential pkg-config libssl-dev git && \
    apt-get clean

# 2. Instalar Rust
RUN curl https://sh.rustup.rs -sSf | sh -s -- -y --default-toolchain nightly

ENV PATH="/root/.cargo/bin:${PATH}"
ENV EN_DOCKER=1

WORKDIR /app

# 3. Copiar TOML para cache de dependencias
COPY LLM/Cargo.toml ./LLM/
COPY common/Cargo.toml ./common/
COPY Cargo.lock ./
RUN mkdir -p LLM/src common/src
RUN cd LLM && cargo +nightly build --release || true

# 4. Copiar el código real
COPY LLM /app/LLM
COPY common /app/common
COPY llm.conf /app/llm.conf

# 5. Compilar el binario
WORKDIR /app/LLM
RUN cargo +nightly build --release --bin llm_microservice

# 6. Renombrarlo como nodo_main para que funcione el CMD estándar
RUN cp ./target/release/llm_microservice /app/nodo_main

CMD ["./nodo_main"]
