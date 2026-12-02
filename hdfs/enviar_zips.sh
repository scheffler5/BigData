#!/bin/sh
# Envia os ZIPs já baixados no Mac para o servidor (Tailscale pessoal), mais rápido que baixar da Receita no servidor.
RAIZ=$(cd "$(dirname "$0")/.." && pwd)
for f in "$RAIZ"/data/bronze/_zips/2026-10/*.zip; do
  SSH_ASKPASS="$RAIZ/hdfs/ssh_servidor.sh" SSH_ASKPASS_REQUIRE=force SSH_ASKPASS_MODE=1 \
    scp -q -o ConnectTimeout=30 "$f" servidor3-pessoal:cnpj-bigdata/zips/ && echo "enviado $(basename "$f")"
done; echo FIM_ENVIO
