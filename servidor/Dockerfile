FROM debian:bullseye-slim

# 1. Dependencias necesarias
RUN apt-get update && apt-get install -y \
    curl build-essential pkg-config libssl-dev git

# 2. Instalar Rust (stable por defecto)
RUN curl https://sh.rustup.rs -sSf | sh -s -- -y
ENV PATH="/root/.cargo/bin:${PATH}"

# 3. Copiar todo el proyecto
WORKDIR /app
COPY . .

# 4. Symlink para que funcionen los paths relativos como ../common
RUN ln -s /app/common /common

# 5. Build release del binario
WORKDIR /app/servidor
RUN cargo build --release --bin nodo_main

# 6. Ejecutar
CMD ["/app/target/release/nodo_main"]
