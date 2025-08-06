# Etapa 1: compilación
FROM rustlang/rust:nightly AS builder

ENV RUSTFLAGS="-C target-feature=-crt-static"
WORKDIR /app_docker

RUN echo '[workspace]\nmembers = ["common", "microservicio"]\nresolver = "3"' > Cargo.toml

# Copiar TOMLs para cachear dependencias
COPY Cargo.lock ./
COPY microservicio/Cargo.toml microservicio/
COPY common/Cargo.toml common/

RUN mkdir -p microservicio/src common/src

RUN cd microservicio && cargo build --release --bin microservicio || true

COPY microservicio /app_docker/microservicio
COPY common /app_docker/common

WORKDIR /app_docker/microservicio
RUN cargo build --release --bin microservicio

# Etapa 2: imagen final
FROM debian:bookworm

RUN apt-get update && apt-get install -y libssl-dev && rm -rf /var/lib/apt/lists/*

ENV EN_DOCKER=1
WORKDIR /app_docker

COPY --from=builder /app_docker/target/release/microservicio ./microservicio


CMD ["./microservicio"]
