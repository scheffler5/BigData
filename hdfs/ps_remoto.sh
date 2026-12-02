#!/bin/sh
# Executa um script PowerShell local no servidor:  hdfs/ps_remoto.sh arquivo.ps1
RAIZ=$(cd "$(dirname "$0")/.." && pwd)
B=$( (echo "\$ProgressPreference='SilentlyContinue'"; cat "$1") | iconv -f utf-8 -t utf-16le | base64 | tr -d '\n')
"$RAIZ/hdfs/ssh_servidor.sh" "powershell -NoProfile -NonInteractive -OutputFormat Text -EncodedCommand $B" 2>&1 | grep -v CLIXML | LC_ALL=C tr -d '\r\000' | iconv -c -f cp850 -t utf-8
