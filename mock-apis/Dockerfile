FROM rust:1 AS build
WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:trixie-slim
COPY --from=build /app/target/release/mock-apis /usr/local/bin/mock-apis
CMD ["mock-apis"]
