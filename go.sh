#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
if [[ ! -e .env ]]; then
  cp -n .env.example .env
fi
mkdir -p bin
go build -trimpath -o bin/market-regime-server .
exec ./bin/market-regime-server
