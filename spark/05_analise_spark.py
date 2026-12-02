"""Análises de desempenho do Spark (Parte 2): plano de execução, broadcast x sort-merge, CSV x Parquet,
poda de partições e escala por número de executores. Cada configuração roda `--reps` vezes (1ª = fria).
Mede tempo, nº de tarefas e volume de shuffle (API REST da Spark UI do driver).

spark-submit [--conf spark.executor.instances=N ...] 05_analise_spark.py --exp {join,formato,particao,escala} [--reps 5]
"""
import argparse, json, os, time, urllib.request
import pandas as pd
from pyspark.sql import functions as F
from common import *

ap = argparse.ArgumentParser(); ap.add_argument("--exp", required=True, choices=["join", "formato", "particao", "escala"])
ap.add_argument("--reps", type=int, default=5); a = ap.parse_args()
spark = get_spark(f"05_{a.exp}", spark__sql__shuffle__partitions="64")
sc = spark.sparkContext; execs = spark.conf.get("spark.executor.instances", "?")
SIL = lambda: spark.read.parquet(f"{SILVER}/estabelecimentos")

def stats_ui():
    """soma tarefas e bytes de shuffle de todos os estágios da aplicação (API REST da UI do driver)."""
    try:
        d = json.load(urllib.request.urlopen(f"http://localhost:4040/api/v1/applications/{sc.applicationId}/stages", timeout=10))
        return sum(s.get("numTasks", 0) for s in d), sum(s.get("shuffleReadBytes", 0) for s in d) / 1e6, sum(s.get("shuffleWriteBytes", 0) for s in d) / 1e6
    except Exception:
        return None, None, None

linhas = []
def medir(nome_exp, tec, formato, fracao, fn, obs=""):
    for rep in range(1, a.reps + 1):
        spark.catalog.clearCache(); t_ant = stats_ui(); t0 = time.perf_counter()
        n = fn(); dt = time.perf_counter() - t0; t_dep = stats_ui()
        tarefas = None if None in t_dep or None in t_ant else t_dep[0] - t_ant[0]
        shuf = None if None in t_dep or None in t_ant else round((t_dep[1] - t_ant[1]) + (t_dep[2] - t_ant[2]), 1)
        linhas.append({"Experimento": nome_exp, "Tecnologia": tec, "Formato": formato, "Fração_dados": fracao, "Executores": execs,
                       "Repetição": rep, "Tempo_s": round(dt, 3), "shuffle_mb": shuf, "tarefas": tarefas, "linhas_resultado": n,
                       "observacao": ("fria; " if rep == 1 else "") + obs})
        print(nome_exp, tec, rep, round(dt, 2), "s", flush=True)

planos = {}
if a.exp == "join":                                    # broadcast x sort-merge: Silver 2025 x tabela de municípios IBGE
    mun = spark.read.parquet(f"{BRONZE}/ibge/municipios").select(F.col("cod_municipio").cast("long").alias("cod_municipio_ibge"), "nome_uf")
    base = lambda: SIL().where("ano_inicio = 2025")
    for modo, thr in [("broadcast_join", 10 * 1024 * 1024), ("sort_merge_join", -1)]:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", thr)
        q = lambda: base().join(mun, "cod_municipio_ibge", "left").groupBy("nome_uf").count()
        planos[modo] = q()._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
        medir("JOIN", f"spark_{modo}", "parquet_hdfs", "ano=2025", lambda: q().count())
elif a.exp == "formato":                                # CSV x Parquet: mesmo conteúdo (arquivo Estabelecimentos9)
    csv = f"{BRONZE}/_staging_csv/Estabelecimentos9.csv"
    pq = spark.read.parquet(f"{BRONZE}/estabelecimentos").where("_arquivo_origem = 'Estabelecimentos9.csv'")
    medir("FORMATO", "spark", "csv", "1 arquivo", lambda: ler_csv(spark, csv, COLS_ESTAB).groupBy("uf").count().count(), "multiLine, schema explícito")
    medir("FORMATO", "spark", "parquet", "1 arquivo", lambda: pq.groupBy("uf").count().count())
    planos["csv"] = ler_csv(spark, csv, COLS_ESTAB).groupBy("uf").count()._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
elif a.exp == "particao":                               # poda de partições
    full = SIL()
    medir("PARTICAO", "spark", "parquet_particionado", "ano=2025 (com poda)", lambda: full.where("ano_inicio = 2025").groupBy("uf").count().count(), "filtro na coluna de partição")
    medir("PARTICAO", "spark", "parquet_particionado", "ano=2025 (sem poda)", lambda: full.where(F.year("data_inicio_atividade") == 2025).groupBy("uf").count().count(), "filtro em coluna comum: lê tudo")
    planos["com_poda"] = full.where("ano_inicio = 2025")._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
elif a.exp == "escala":                                 # speedup em função do nº de executores (carga: agregação com shuffle)
    q = lambda: SIL().groupBy("uf", "cnae_secao", "porte_empresa", "ano_inicio").agg(F.countDistinct("cnpj_basico").alias("empresas"),
                F.count("*").alias("estab"), F.sum("capital_social").alias("capital")).count()
    medir("ESCALA", "spark_yarn", "parquet_hdfs", "completo", q, f"cores/executor={spark.conf.get('spark.executor.cores', '?')}")
out = "/tmp/benchmarks_spark.csv"
pd.DataFrame(linhas).to_csv(out, mode="a", header=not os.path.exists(out), index=False)
if planos: json.dump(planos, open(f"/tmp/planos_{a.exp}.json", "w"), ensure_ascii=False, indent=1)
print("ANALISE_OK", a.exp, flush=True); spark.stop()
