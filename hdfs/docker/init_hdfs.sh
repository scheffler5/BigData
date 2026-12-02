#!/bin/bash
# Roda dentro do contêiner "spark": prepara diretórios do data lake e o pacote de bibliotecas do Spark no HDFS.
set -e
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /datalake/bronze /datalake/silver /datalake/gold /spark-eventlogs /spark /user/hadoop
if ! hdfs dfs -test -e /spark/spark-libs.zip; then
  cd /opt/spark/jars && python3 -c "import shutil; shutil.make_archive('/tmp/spark-libs','zip','.')"
  hdfs dfs -put -f /tmp/spark-libs.zip /spark/ && rm /tmp/spark-libs.zip
fi
hdfs dfs -ls /datalake /spark
