#!/bin/bash
# encerra jobs Spark/YARN em execução (usado pela guarda de disco)
pkill -f spark-submit
for a in $(yarn application -list 2>/dev/null | grep -o 'application_[0-9_]*'); do yarn application -kill "$a"; done
echo "apps restantes: $(yarn application -list 2>/dev/null | grep -c application_)"
