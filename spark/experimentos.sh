#!/bin/bash
# Experimentos de desempenho do Spark (resultados acumulados em /tmp/benchmarks_spark.csv no contêiner).
cd /home/hadoop/spark
for exp in join formato particao; do
  echo "=== $exp $(date +%H:%M:%S)"
  spark-submit --py-files common.py 05_analise_spark.py --exp $exp --reps 5 > /data/landing/05_$exp.log 2>&1 || { echo "FALHA em $exp"; exit 1; }
done
for n in 1 2 3; do   # speedup: n executores de 1 núcleo / 768 MB (cabem no limite de memória do YARN)
  echo "=== escala n=$n $(date +%H:%M:%S)"
  spark-submit --py-files common.py --conf spark.executor.instances=$n --conf spark.executor.cores=1 --conf spark.executor.memory=768m \
     05_analise_spark.py --exp escala --reps 5 > /data/landing/05_escala_$n.log 2>&1 || { echo "FALHA em escala $n"; exit 1; }
done
echo EXPERIMENTOS_FIM
