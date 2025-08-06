# 1. Imagen base mínima
FROM debian:bullseye-slim

# 2. Instalar Rust y dependencias mínimas
RUN apt-get update && apt-get install -y curl build-essential pkg-config libssl-dev git && apt-get clean
RUN curl https://sh.rustup.rs -sSf | sh -s -- -y --default-toolchain nightly
ENV PATH="/root/.cargo/bin:${PATH}"
ENV EN_DOCKER=1

# 3. Crear workspace limpio y generar Cargo.toml
WORKDIR /app_docker
RUN echo '[workspace]\nmembers = ["servidor","common","LLM"]\nresolver = "3"' > Cargo.toml

# 4. Copiar TOMLs de crates (para cachear dependencias)
COPY Cargo.lock ./
COPY LLM/Cargo.toml ./LLM/
COPY common/Cargo.toml ./common/
COPY servidor/Cargo.toml ./servidor/

# 5. Crear carpetas vacías para build parcial
RUN mkdir -p LLM/src common/src servidor/src
RUN cd LLM && cargo +nightly build --release || true

# 6. Copiar el código fuente real
COPY LLM ./LLM
COPY common ./common
COPY servidor ./servidor
COPY llm.conf ./llm.conf

# 7. Compilar binario final
WORKDIR /app_docker/LLM
RUN cargo +nightly build --release --bin llm

# 8. Dejar binario en la raíz para ejecución
RUN cp /app_docker/LLM/target/release/llm /app_docker/llm_microservice


# 9. Comando por defecto
CMD ["./llm_microservice"]
