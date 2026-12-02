#!/bin/sh
# Liga/desliga os contêineres do projeto no servidor. Parar NÃO apaga dados (ficam nos volumes).
# Uso: hdfs/cluster.sh {ligar|desligar|status|postgres-ligar|postgres-desligar}
DIR=$(cd "$(dirname "$0")" && pwd); T=$(mktemp) || exit 1; trap 'rm -f "$T"' EXIT
SERVICOS="namenode datanode resourcemanager nodemanager spark"
STATUS='docker compose --profile postgres ps -a --format "table {{.Service}}\t{{.State}}\t{{.Status}}" 2>&1 | Out-String'
cat "$DIR/remoto_env.ps1" > "$T"
case "$1" in
  ligar)             cat "$DIR/abrir_docker.ps1" >> "$T"; echo "docker compose up -d --no-build $SERVICOS 2>&1 | Out-String" >> "$T" ;;
  desligar)          echo "docker compose --profile postgres stop 2>&1 | Out-String" >> "$T" ;;
  postgres-ligar)    cat "$DIR/abrir_docker.ps1" >> "$T"; echo "docker compose --profile postgres up -d postgres 2>&1 | Out-String" >> "$T" ;;
  postgres-desligar) echo "docker compose --profile postgres stop postgres 2>&1 | Out-String" >> "$T" ;;
  status)            : ;;
  *) echo "uso: $0 {ligar|desligar|status|postgres-ligar|postgres-desligar}"; exit 2 ;;
esac
echo "$STATUS" >> "$T"
"$DIR/ps_remoto.sh" "$T"
