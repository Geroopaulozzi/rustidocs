FROM rustlang/rust:nightly AS builder

# 1. Directorio de trabajo
WORKDIR /app

# 2. Copiar todo el proyecto al contenedor
COPY . .

# 3. Symlink para que funcionen los paths relativos como ../common
RUN ln -s /app/common /common

# 4. Moverse al directorio del binario principal y compilar
WORKDIR /app/servidor
RUN echo "👉 Compilando nodo_main..." && \
    cargo build --release --bin nodo_main && \
    echo "✅ Compilado exitosamente"

# 5. Ejecutar el binario compilado (opcional si usás múltiples servicios)
CMD ["/app/target/release/nodo_main"]
