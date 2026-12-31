# Arbitrage Scanner auto-arbitrage bot

[Русский](README.ru.md)

The bot runs on your server with your exchange API keys and executes the trades that the Arbitrage Scanner auto-arbitrage server sends it. Your exchange keys never leave your server: the Arbitrage Scanner server does not get them and places no orders itself. Without a connection to our server the bot opens no new trades.

## What the bot does

- Receives a ready trade plan from the server and executes it: two legs on two exchanges, or spot and perpetual on one, as limit IOC orders at the plan's prices. It never buys or sells worse than the limit.
- If the second leg does not fill in time, it closes the first. It never leaves a leg without its pair.
- Right after an entry it places emergency stops for the perpetual legs on the exchanges. They work even if the bot or its connection to the server is down.
- If one leg is closed by the exchange (a stop, a liquidation), it closes the other.
- Stays within your limits: per leg, on all positions together, on the number of positions, on leverage, on the daily loss.
- Keeps a journal of every order locally (`data/journal/`) and sends it to the server.

## Risks

The bot trades your money. An arbitrage trade can close at a loss: prices move while the second leg fills, fees and funding eat the spread, an exchange can delay an order or halt a coin. The bot's limits cap the size of positions and the daily loss, but they do not guarantee a profit. Start with small limits and raise them once you have seen the results.

## What you need

1. **Auto-arbitrage access**: an Arbitrage Scanner API key with auto-arbitrage enabled. Your Arbitrage Scanner manager issues it. A regular API key without auto-arbitrage will not connect.
2. **Exchange accounts** with USDT and API keys (see below).
3. **A Linux server (x86_64) with Docker** and Docker Compose v2, preferably close to the exchanges and with accurate time (NTP). Building the image takes about 2 GB of memory and a few minutes; the running bot needs 256 MB. Without Docker you can run the ready-made binary, see [Without Docker](#without-docker).

## Exchange keys

On each exchange create a key **with read and trade rights only (spot and derivatives)**. The bot refuses to start with a key that may withdraw. On Gate do not enable withdraw; the wallet right only moves funds between your own Gate accounts and may stay.

Bind the key to your server's IP. Some exchanges (Bybit) disable unbound keys after about 3 months.

Supported:
- **Bybit** (USDT perpetuals, unified account). The bot switches to one-way position mode itself.
- **OKX** (USDT swaps, cross margin). The bot switches to net mode itself; OKX requires no open positions for that.
- **KuCoin, MEXC, Gate, BingX** (USDT perpetuals). Spot and futures are separate wallets there: keep USDT on both.

USDT spot trades on all six. The bot sells only the coins it bought itself; your own coins on the same account are left alone.

Do not trade perpetuals on the bot's symbols by hand from its account: an exchange keeps one position per symbol, and your trades would mix with the bot's. A separate sub-account for the bot is best.

## Install

On the server:

```sh
git clone https://github.com/ArbitrageScanner/auto-arbitrage-bot.git autoarb-bot
cd autoarb-bot
./install.sh
```

The script checks Docker, creates the data folder `data/` and the key file `master.key` (see [Security](#security)), builds the image from these sources, starts the bot and prints the **setup code** for the first login. You can also find the code later: `docker logs autoarb`.

The control panel listens only on the server itself (127.0.0.1:8787); the bot listens on nothing outside. From your computer, open a tunnel and go to the panel:

```sh
ssh -N -L 8787:127.0.0.1:8787 user@your-server
# browser: http://127.0.0.1:8787
```

At the first login the panel asks for the setup code and a panel password. Everything else is set in the panel:
1. **Exchanges and keys**: the Arbitrage Scanner API key and the exchange keys. "Check" shows a key's rights and balances without saving anything.
2. **Limits**: per leg, all positions, number of positions, leverage, daily loss.
3. Once everything is set, the bot connects to the exchanges and to the server by itself. Changes to a running bot take effect with "Apply": trading restarts between trades, open positions stay.

The Overview tab shows capital, positions with their stops on the exchanges, balances, the journal, and the Pause and Close all buttons. Both work without a connection to the server.

## Cabinet

The auto-arbitrage results for your account (trades, capital, why entries stopped) are in the cabinet: https://screener-v3.arbitragescanner.io/autoarb/. Sign in with the same Arbitrage Scanner API key the bot uses. The bot's panel shows what the bot sees on your exchanges; the cabinet shows what the server sees.

## Update

```sh
cd autoarb-bot
git pull
./install.sh
```

The script rebuilds the image and restarts the bot. Data, keys and open positions are kept: on stop the bot waits up to a minute for trades in progress, and the stops protect the positions on the exchanges meanwhile.

## Command line

Works without a connection to the server:

```sh
docker exec autoarb autoarb-bot pause       # no new trades
docker exec autoarb autoarb-bot resume
docker exec -it autoarb autoarb-bot close-all   # pause and close every position at market
docker exec autoarb autoarb-bot status
```

If the bot is stopped, `close-all` connects to the exchanges and closes the positions itself (it asks for the panel password if there is no key file):

```sh
docker compose run --rm -it autoarb close-all
```

Stop: `docker compose down`. The bot takes no new trades and waits up to a minute for those in progress. Open positions stay on the exchanges with their stops; to close them, run `close-all` first.

## Security

- The exchange keys and the Arbitrage Scanner API key are kept in `data/secrets.enc`, encrypted (ChaCha20-Poly1305) with a random data key. The data key itself is stored only encrypted: by the panel password (Argon2id) and, in automatic mode, by the key file `master.key`. The `data/` folder opens nothing without the password or the key file.
- **Automatic mode** (the default, the key file is mounted in `compose.yaml`): after a server reboot the bot opens the keys itself and keeps watching the positions. Keep `master.key` apart from backups of `data/`.
- **Manual mode** (remove `environment` and `secrets` from `compose.yaml`, or switch in the panel): only the panel password opens the keys. After every restart the bot waits for you: it does not trade or watch positions, only the exchanges' stops protect them.
- Panel: 127.0.0.1 only, a password of at least 10 characters, after 5 wrong attempts a pause that doubles up to 15 minutes. A session lasts 30 minutes idle and 12 hours at most. Keys are never sent back to the browser: only their first characters are shown.
- The bot refuses an exchange key that may withdraw.

## Troubleshooting

- **The bot does not connect to the server.** Check the Arbitrage Scanner API key in the panel. If the key is right and the connection does not come up, contact your manager: the key needs auto-arbitrage enabled.
- **The server disconnects the bot.** Only one bot may run on one API key: do not start a second copy.
- **A clock warning.** The bot takes the time from the exchanges and the server, so an inaccurate clock does not affect trading, but it warns when the drift exceeds 5 seconds. Enable NTP: `timedatectl set-ntp true`.
- **Forgot the panel password.** Stop the bot, delete `data/secrets.enc`, run `./install.sh` and set the keys again. Positions, journal and settings are kept. Without the password and `master.key` the old file cannot be opened.
- **What is going on.** `docker logs --tail 200 autoarb` and the Journal tab in the panel.

## Without Docker

Each release is one static file `autoarb-bot-X.Y.Z-linux-x86_64` (runs on any x86_64 Linux) with `SHA256SUMS` next to it, under this repository's [Releases](https://github.com/ArbitrageScanner/auto-arbitrage-bot/releases). Check the checksum first:

```sh
sha256sum -c --ignore-missing SHA256SUMS
sudo install -m 755 autoarb-bot-X.Y.Z-linux-x86_64 /usr/local/bin/autoarb-bot
sudo useradd --system --home-dir /var/lib/autoarb --create-home autoarb
sudo -u autoarb sh -c 'umask 077; head -c 32 /dev/urandom | base64 > /var/lib/autoarb/master.key'
```

A systemd service, `/etc/systemd/system/autoarb.service`:

```ini
[Unit]
Description=autoarb-bot
After=network-online.target time-sync.target
Wants=network-online.target

[Service]
User=autoarb
WorkingDirectory=/var/lib/autoarb
Environment=AUTOARB_MASTER_FILE=/var/lib/autoarb/master.key
ExecStart=/usr/local/bin/autoarb-bot -c /var/lib/autoarb/config.toml run
Restart=on-failure
RestartSec=5
# A stop waits for trades in progress (up to a minute).
TimeoutStopSec=90
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
ReadWritePaths=/var/lib/autoarb

[Install]
WantedBy=multi-user.target
```

```sh
sudo systemctl daemon-reload && sudo systemctl enable --now autoarb
journalctl -u autoarb | grep "setup code"     # the setup code for the first login
sudo -u autoarb autoarb-bot -c /var/lib/autoarb/config.toml status
```

`config.toml` is optional: without it the data lives in `/var/lib/autoarb/data`. Example: [bot/config.example.toml](bot/config.example.toml). For manual mode remove the `Environment=AUTOARB_MASTER_FILE=…` line. The `pause`, `resume`, `close-all`, `status` commands run as `sudo -u autoarb autoarb-bot -c /var/lib/autoarb/config.toml <command>`. Update: replace the file in `/usr/local/bin` and run `sudo systemctl restart autoarb`.

## Not yet

- Transfers between the spot and futures wallets (KuCoin, MEXC, Gate, BingX): keep USDT on both.

Building from source and tests: [DEVELOPMENT.md](DEVELOPMENT.md).

## License

The bot is meant for use with the Arbitrage Scanner service. You may run, study and change it for yourself; you may not resell it or build a competing service on it. Full terms: [LICENSE](LICENSE).
