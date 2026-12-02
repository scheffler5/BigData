#!/bin/bash
# fsck do HDFS por camada: tamanho, nº de blocos, replicação (Etapa 1 da Parte 2)
for p in /datalake/bronze/raw /datalake/bronze/estabelecimentos /datalake/bronze/empresas /datalake/silver/estabelecimentos /datalake/gold; do
  echo "== $p"
  hdfs fsck $p -blocks 2>/dev/null | grep -E "Total size|Total files|Total blocks|Minimally replicated|Average block replication|Default replication|Corrupt blocks|Under-replicated|Status"
done
hdfs dfs -df -h / | tail -1
