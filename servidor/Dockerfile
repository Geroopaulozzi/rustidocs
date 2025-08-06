# Etapa 1: Build del binario
FROM rustlang/rust:nightly AS builder

# 1. Directorio de trabajo
WORKDIR /app_docker

# 👉 Crear Cargo.toml del workspace evitando "app/"
RUN echo '[workspace]\nmembers = ["common", "servidor"]\nresolver = "3"' > Cargo.toml

# 2. Copiar lockfile
COPY Cargo.lock ./

# 3. Copiar tomls para cachear dependencias
COPY servidor/Cargo.toml servidor/
COPY common/Cargo.toml common/

# 4. Crear dirs vacíos para evitar errores de dependencias
RUN mkdir -p servidor/src common/src

# 5. Cachear compilación de dependencias (puede fallar sin src, por eso || true)
RUN echo "⏳ Compilando dependencias..." && \
    cargo build --release || true

# 6. Copiar el resto del código fuente
COPY . .

# 7. Compilar binario `nodo_main`
WORKDIR /app_docker/servidor
RUN echo "🚀 Compilando nodo_main..." && \
    cargo build --release --bin nodo_main && \
    echo "✅ Binario compilado"

# Etapa 2: Imagen final mínima
FROM debian:bullseye-slim

# 8. Instalar certificados si el binario los necesita
# RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

# 9. Directorio de ejecución
WORKDIR /app_docker

# 10. Copiar el binario final
COPY --from=builder /app_docker/servidor/target/release/nodo_main ./nodo_main

# 11. Definir comando por defecto
CMD ["./nodo_main"]
