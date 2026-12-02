"""Executa as 10 consultas da Gold (e 3 equivalentes na Silver), 5 repetições cada (1ª = execução "fria").
Grava resultados em /tmp/benchmarks_spark.csv (formato de benchmarks/resultados.csv) e a saída de cada consulta em /tmp/saidas/.

spark-submit 04_consultas.py [--reps 5]
"""
import argparse, os, re, time, json
import pandas as pd
from common import *

ap = argparse.ArgumentParser(); ap.add_argument("--reps", type=int, default=5); ap.add_argument("--db", default="gold"); a = ap.parse_args()
spark = get_spark("04_consultas", spark__sql__shuffle__partitions="64", spark__sql__catalogImplementation="hive",
                  spark__sql__warehouse__dir=f"{GOLD}/_warehouse",
                  spark__hadoop__javax__jdo__option__ConnectionURL="jdbc:derby:;databaseName=/data/landing/metastore_db;create=true")
spark.read.parquet(f"{SILVER}/estabelecimentos").createOrReplaceTempView("silver")
execs = spark.conf.get("spark.executor.instances", "?")
def consultas(arq):
    txt = open(arq).read(); partes = re.split(r"^-- (Q\d+|S\d+) \| ", txt, flags=re.M)
    return [(partes[i], partes[i + 1].split("\n", 1)[0], partes[i + 1].split("\n", 1)[1].strip().rstrip(";")) for i in range(1, len(partes), 2)]
os.makedirs("/tmp/saidas_" + a.db, exist_ok=True); linhas = []; planos = {}
lotes = [("/home/hadoop/warehouse/consultas.sql", "spark_sql_gold" if a.db == "gold" else "spark_sql_recorte", "parquet_hdfs")]
if a.db == "gold": lotes.append(("/home/hadoop/warehouse/consultas_silver.sql", "spark_sql_silver", "parquet_hdfs"))
for arq, tec, fmt in lotes:
    for cod, pergunta, sql in consultas(arq):
        sql = sql.replace("gold.", f"{a.db}.")
        for rep in range(1, a.reps + 1):
            spark.catalog.clearCache()
            t0 = time.perf_counter(); rows = spark.sql(sql).collect(); dt = time.perf_counter() - t0
            linhas.append({"Experimento": "CONSULTAS", "Tecnologia": tec, "Formato": fmt, "Fração_dados": "completo", "Executores": execs,
                           "Repetição": rep, "Tempo_s": round(dt, 3), "consulta": cod, "linhas_resultado": len(rows),
                           "observacao": "fria" if rep == 1 else ""})
            if rep == 1:
                pd.DataFrame([r.asDict() for r in rows]).to_csv(f"/tmp/saidas_{a.db}/{tec}_{cod}.csv", index=False)
                planos[f"{tec}_{cod}"] = spark.sql(sql)._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
        print(cod, [l["Tempo_s"] for l in linhas if l["consulta"] == cod and l["Tecnologia"] == tec], flush=True)
pd.DataFrame(linhas).to_csv(f"/tmp/benchmarks_spark_{a.db}.csv", index=False)
json.dump(planos, open(f"/tmp/planos_explain_{a.db}.json", "w"), ensure_ascii=False, indent=1)
print("CONSULTAS_OK", len(linhas), flush=True); spark.stop()
