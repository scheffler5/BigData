#!/bin/sh
# uso: hdfs/monitor.sh LOG_NO_CONTEINER PADRAO_DE_FIM [segundos]   -> imprime o estado quando muda; termina ao achar o padrão
RAIZ=$(cd "$(dirname "$0")/.." && pwd); LOG=$1; FIM=$2; INT=${3:-60}; T=$(mktemp); trap 'rm -f "$T"' EXIT
{ cat "$RAIZ/hdfs/remoto_env.ps1"; echo "\$LOGFILE='$LOG'"; cat "$RAIZ/hdfs/estado.ps1"; } > "$T"
ult=""
while :; do
  l=$("$RAIZ/hdfs/ps_remoto.sh" "$T" | grep -v '^\s*$' | tail -1)
  s=$(echo "$l" | sed 's/C: livre [0-9,.]* GB | RAM livre [0-9,.]* GB | //')
  [ "$s" != "$ult" ] && { echo "$(date +%H:%M) $l"; ult="$s"; }
  livre=$(echo "$l" | sed -n 's/^C: livre \([0-9]*\).*/\1/p'); [ -n "$livre" ] && [ "$livre" -lt 12 ] && { echo "ALERTA: pouco espaço ($livre GB)"; }
  echo "$l" | grep -qE "$FIM" && { echo "FIM_DETECTADO"; exit 0; }
  sleep "$INT"
done
