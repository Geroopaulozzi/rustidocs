FROM debian:bullseye-slim

# 1. Instalar dependencias necesarias para compilar
RUN apt-get update && apt-get install -y \
    curl build-essential pkg-config libssl-dev git && \
    apt-get clean

# 2. Instalar rustup y la toolchain nightly
RUN curl https://sh.rustup.rs -sSf | sh -s -- -y --default-toolchain nightly

# 3. Agregar Rust al PATH
ENV PATH="/root/.cargo/bin:${PATH}"
ENV EN_DOCKER=1

# 4. Crear carpeta de trabajo
WORKDIR /app

# 5. Copiar código fuente completo necesario
COPY common /app/common
COPY microservicio /app/microservicio

# 6. Compilar el binario con Rust nightly
WORKDIR /app/microservicio
RUN cargo +nightly build --release

# 7. Ejecutar el binario
CMD ["./target/release/microservicio"]
