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
    cargo install --path . --bin nodo_main --root /app_docker/bin && \
    echo "✅ Binario instalado en /app_docker/bin/bin/nodo_main"

# Etapa 2: Imagen final mínima
FROM debian:bookworm

# 8. Directorio de ejecución
WORKDIR /app_docker

# 9. Copiar el binario final desde la etapa anterior
COPY --from=builder /app_docker/bin/bin/nodo_main ./nodo_main

# 10. Comando por defecto
CMD ["./nodo_main"]
