#!/bin/bash
# Encadeia os jobs Spark; para no primeiro erro. Uso (no contêiner spark): bash pipeline_spark.sh [etapas...]
cd /home/hadoop/spark
run() { echo "=== $1 $(date +%H:%M:%S)"; spark-submit --py-files common.py "$@" || { echo "FALHA em $1"; exit 1; }; }
for e in "${@:-02_silver 02b_validar_silver 03_gold 04_consultas}"; do
  for j in $e; do run "$j.py" > "/data/landing/$j.log" 2>&1 || { echo "FALHA em $j (ver /data/landing/$j.log)"; exit 1; }; echo "ok $j $(date +%H:%M:%S)"; done
done
echo PIPELINE_FIM
