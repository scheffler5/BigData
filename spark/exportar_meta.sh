#!/bin/bash
rm -rf /tmp/exp_meta && mkdir -p /tmp/exp_meta
for d in bronze silver gold; do hdfs dfs -get "/datalake/$d/_metadados/*" /tmp/exp_meta/ 2>&1 | grep -v "File exists" ; done
hdfs dfs -get /datalake/bronze/_metadados/coleta_hdfs.csv /tmp/exp_meta/ 2>/dev/null
ls /tmp/exp_meta
