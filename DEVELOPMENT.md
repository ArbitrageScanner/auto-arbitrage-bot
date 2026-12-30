# Development

The bot is a Rust workspace:

- [bot/](bot/) — the bot: the link to the server, plan execution, limits, the journal, the panel (`bot/src/panel/`), the command line.
- [venues/](venues/) — exchange adapters (Bybit, OKX, KuCoin, MEXC, Gate, BingX) over their private APIs: lot rules, IOC orders, reduce-only stops, positions, balances, key permissions.
- [proto/](proto/) — the messages between the server and the bot.

## Build

```sh
cargo build --release --locked      # target/release/autoarb-bot
docker build -t autoarb-bot .        # the image install.sh builds
```

Rust 1.90 or newer. A static binary for any x86_64 Linux:

```sh
rustup target add x86_64-unknown-linux-musl
cargo build --release --locked -p autoarb-bot --target x86_64-unknown-linux-musl
```

## Tests

```sh
cargo test                     # plans on the exchange simulator, the link, the panel (bot/tests/)
cargo test -- --ignored        # also the exchanges' public endpoints, live (no keys needed)
cargo clippy --all-targets
cargo fmt --check
```

The panel on the simulator and a fake server, password `demo-password`:

```sh
cargo run -p autoarb-bot --example panel_demo -- /tmp/autoarb-demo
# http://127.0.0.1:8787
```

## Without the server

`autoarb-bot plan FILE.json` runs the commands in the file against the configured exchanges, without the server. The command format is in [proto/src/lib.rs](proto/src/lib.rs). It trades real money on real keys.
