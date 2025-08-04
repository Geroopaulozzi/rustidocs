FROM rustlang/rust:nightly AS builder

# 1. Crear directorio de trabajo
WORKDIR /app

# 2. Copiar solo los archivos de dependencias primero
COPY Cargo.toml Cargo.lock ./
COPY servidor/Cargo.toml servidor/
COPY common/Cargo.toml common/
COPY microservicio/Cargo.toml microservicio/
# (agregá otros subproyectos si tenés más crates)

# 3. Crear directorio de fuentes vacíos para que el build no falle
RUN mkdir -p servidor/src common/src microservicio/src

# 4. Compilar dependencias (esto es lo que más tarda)
RUN echo "⏳ Compilando dependencias..." && \
    cargo build --release || true

# 5. Ahora sí, copiá el resto del código
COPY . .

# 6. Volvé al directorio del binario principal
WORKDIR /app/servidor

# 7. Compilá el binario final
RUN echo "🚀 Compilando nodo_main..." && \
    cargo build --release --bin nodo_main && \
    echo "✅ Binario compilado"

# 8. Comando por defecto
CMD ["/app/target/release/nodo_main"]
