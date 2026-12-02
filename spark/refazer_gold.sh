#!/bin/bash
# Gold -> recorte -> consultas (recorte e Gold completa) -> exportação. Para no primeiro erro.
cd /home/hadoop/spark
roda() { n=$1; shift; echo "=== $n $(date +%H:%M:%S)"; spark-submit --py-files common.py "$@" > "/data/landing/$n.log" 2>&1 || { echo "FALHA $n"; exit 1; }; }
roda 03_gold 03_gold.py
roda 06_recorte 06_recorte.py
roda 04_recorte 04_consultas.py --db gold_recorte
roda 04_gold2 04_consultas.py --db gold
bash exportar_recorte.sh
echo REFAZER_FIM
