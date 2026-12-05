#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
docker compose version >/dev/null

umask 077

if [[ ! -e .env ]]; then
    secret_key=$(openssl rand -hex 32)
    (set -o noclobber; printf 'SECRET_KEY=%s\n' "$secret_key" > .env)
fi

if [[ ! -e tls/pgassistant.pem ]]; then
    mkdir -p tls
    chmod 700 tls
    tls_temp=$(mktemp -d tls/.localhost.XXXXXX)
    trap 'rm -rf -- "$tls_temp"' EXIT

    openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
        -subj '/CN=localhost' -addext 'subjectAltName=DNS:localhost' \
        -keyout "$tls_temp/localhost.key" -out "$tls_temp/localhost.crt"
    cat "$tls_temp/localhost.crt" "$tls_temp/localhost.key" > "$tls_temp/pgassistant.pem"
    chmod 644 "$tls_temp/pgassistant.pem"
    mv "$tls_temp/localhost.crt" tls/localhost.crt
    mv "$tls_temp/pgassistant.pem" tls/pgassistant.pem
fi

docker compose up -d
