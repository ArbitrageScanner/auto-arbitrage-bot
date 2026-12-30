# Build: docker build -t autoarb-bot .
FROM rust:1.90-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rustfmt.toml ./
COPY proto proto
COPY venues venues
COPY bot bot
RUN cargo build --release --locked -p autoarb-bot

FROM debian:bookworm-slim
RUN useradd --uid 10001 --create-home autoarb
COPY --from=build /src/target/release/autoarb-bot /usr/local/bin/autoarb-bot
COPY bot/config.example.toml /usr/share/autoarb/config.example.toml
USER autoarb
WORKDIR /work
ENTRYPOINT ["autoarb-bot", "-c", "/work/config.toml"]
CMD ["run"]
