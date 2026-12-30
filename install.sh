#!/bin/sh
# Installs autoarb-bot with Docker, or updates it: run it again after
# `git pull`. Keeps data/ and master.key; builds the image from these
# sources and restarts the bot (open positions stay, with their stops).
set -eu
cd "$(dirname "$0")"

command -v docker >/dev/null 2>&1 || { echo "Docker is required: https://docs.docker.com/engine/install/" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "Docker Compose v2 is required (the 'docker compose' command)" >&2; exit 1; }

# The bot runs as the user who owns data/; as root, as a user of its own.
if [ "$(id -u)" = 0 ]; then uid=10001 gid=10001; else uid=$(id -u) gid=$(id -g); fi
# (Not sourced: bash keeps UID read-only.)
if [ -f .env ]; then
  uid=$(sed -n 's/^UID=//p' .env) gid=$(sed -n 's/^GID=//p' .env)
else
  printf 'UID=%s\nGID=%s\n' "$uid" "$gid" > .env
fi

mkdir -p data
if [ ! -f master.key ]; then
  (umask 077; head -c 32 /dev/urandom | base64 > master.key)
  echo "master.key created: keep it out of backups of data/"
fi
if [ "$(id -u)" = 0 ]; then chown -R "$uid:$gid" data master.key; fi

first=0
[ -f data/secrets.enc ] || first=1

docker compose up -d --build

if [ "$first" = 1 ]; then
  echo "Waiting for the setup code..."
  for _ in $(seq 1 30); do
    code=$(docker logs autoarb 2>&1 | sed -n 's/.*enter the setup code \([^ ]*\).*/\1/p' | tail -n 1)
    [ -n "$code" ] && break
    sleep 1
  done
  echo
  echo "Setup code: ${code:-see 'docker logs autoarb'}"
fi
cat <<MSG

The panel listens on this server's 127.0.0.1:8787. From your computer:
  ssh -N -L 8787:127.0.0.1:8787 $(id -un)@<this server>
then open http://127.0.0.1:8787
MSG
