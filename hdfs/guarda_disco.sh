#!/bin/sh
# uso: hdfs/guarda_disco.sh LOG PADRAO_FIM LIMITE_GB QUEDA_MAX_GB [intervalo]
# Encerra os jobs se o C: ficar abaixo de LIMITE_GB OU cair mais de QUEDA_MAX_GB desde o início da vigilância.
RAIZ=$(cd "$(dirname "$0")/.." && pwd); LOG=$1; FIM=$2; LIM=$3; QMAX=$4; INT=${5:-20}; T=$(mktemp); K=$(mktemp); trap 'rm -f "$T" "$K"' EXIT
{ cat "$RAIZ/hdfs/remoto_env.ps1"; echo "\$LOGFILE='$LOG'"; cat "$RAIZ/hdfs/estado.ps1"; } > "$T"
{ cat "$RAIZ/hdfs/remoto_env.ps1"; cat <<'PS'
cmd /c "`"$DOCKER_EXE`" compose exec -T spark bash /home/hadoop/spark/matar_apps.sh"
PS
} > "$K"
ult=""; base=""
while :; do
  l=$("$RAIZ/hdfs/ps_remoto.sh" "$T" | grep -v '^\s*$' | tail -1)
  livre=$(echo "$l" | sed -n 's/^C: livre \([0-9]*\).*/\1/p')
  [ -z "$base" ] && [ -n "$livre" ] && base=$livre
  s=$(echo "$l" | sed 's/RAM livre [0-9,.]* GB | //')
  [ "$s" != "$ult" ] && { echo "$(date +%H:%M:%S) $l" | cut -c1-200; ult="$s"; }
  if [ -n "$livre" ] && { [ "$livre" -lt "$LIM" ] || [ $((base - livre)) -gt "$QMAX" ]; }; then
    echo "ABORTANDO: C: com $livre GB (inicio $base GB; limites: min $LIM, queda $QMAX)"; "$RAIZ/hdfs/ps_remoto.sh" "$K"; echo ABORTADO; exit 3; fi
  echo "$l" | grep -qE "$FIM" && { echo FIM_DETECTADO; exit 0; }
  sleep "$INT"
done
