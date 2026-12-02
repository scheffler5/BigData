#!/bin/bash
# copia o recorte exportado (HDFS) e as saídas das consultas para /tmp/export2 (para trazer ao Mac)
rm -rf /tmp/export2 && mkdir -p /tmp/export2/gold_export /tmp/export2/saidas_gold /tmp/export2/saidas_gold_recorte
hdfs dfs -get /datalake/gold_recorte/_export/* /tmp/export2/gold_export/ 2>&1 | grep -v "File exists"
hdfs dfs -get /datalake/gold_recorte/recorte_resumo.json /tmp/export2/ 2>/dev/null
cp /tmp/saidas_gold/* /tmp/export2/saidas_gold/ 2>/dev/null; cp /tmp/saidas_gold_recorte/* /tmp/export2/saidas_gold_recorte/
cp /tmp/benchmarks_spark_gold.csv /tmp/benchmarks_spark_gold_recorte.csv /tmp/planos_explain_gold*.json /tmp/export2/ 2>/dev/null
du -sh /tmp/export2/*
