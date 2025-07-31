FROM debian:bullseye-slim

# 1. Instalar dependencias para compilar
RUN apt-get update && apt-get install -y \
    curl build-essential pkg-config libssl-dev git && \
    apt-get clean

# 2. Instalar rustup y toolchain nightly
RUN curl https://sh.rustup.rs -sSf | sh -s -- -y --default-toolchain nightly

# 3. Agregar Rust al PATH
ENV PATH="/root/.cargo/bin:${PATH}"
ENV EN_DOCKER=1

# 4. Crear carpeta de trabajo
WORKDIR /app

# 5. Copiar los archivos mínimos para resolver dependencias
COPY microservicio/Cargo.toml ./microservicio/
COPY common/Cargo.toml ./common/
COPY Cargo.lock ./

# 6. Crear carpetas vacías (para que `cargo` no falle)
RUN mkdir -p microservicio/src common/src

# 7. Compilar dependencias (esta capa se cachea si no cambian los TOML)
RUN cd microservicio && cargo +nightly build --release || true

# 8. Ahora sí, copiamos el resto del código
COPY microservicio /app/microservicio
COPY common /app/common

# 9. Compilar el binario final
WORKDIR /app/microservicio
RUN cargo +nightly build --release --bin microservicio

# 10. Ejecutar el binario
CMD ["./target/release/microservicio"]
