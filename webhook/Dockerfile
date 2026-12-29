FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# glibc + CA certs, no shell or package manager.
FROM gcr.io/distroless/cc-debian12
COPY --from=build /src/target/release/webhook /webhook
# Fewer malloc arenas = lower resident memory; the service is single-threaded anyway.
ENV MALLOC_ARENA_MAX=2
EXPOSE 6027
CMD ["/webhook"]
