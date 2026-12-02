#!/bin/sh
# Acesso ao servidor via Tailscale pessoal. Lê a senha de .env.servidor (ignorado pelo Git); nunca a grava aqui.
RAIZ=$(cd "$(dirname "$0")/.." && pwd)
if [ -n "$SSH_ASKPASS_MODE" ]; then sed -n 's/^SERVER_PASSWORD=//p' "$RAIZ/.env.servidor"; exit 0; fi
SSH_ASKPASS="$RAIZ/hdfs/ssh_servidor.sh" SSH_ASKPASS_REQUIRE=force SSH_ASKPASS_MODE=1 \
  exec ssh -o ConnectTimeout=30 -o NumberOfPasswordPrompts=1 servidor3-pessoal "$@"
