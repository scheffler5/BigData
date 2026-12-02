"""Valida a Silver (Spark) contra a base tratada da Parte 1: contagens por ano x UF para 2015-2025 devem ser IDÊNTICAS.
Também: contagem de linhas por partição, nulos por coluna.

spark-submit 02b_validar_silver.py
"""
import json, os
import pandas as pd
from pyspark.sql import functions as F
from common import *

spark = get_spark("02b_validar_silver")
S = spark.read.parquet(f"{SILVER}/estabelecimentos")
# o CSV está no disco do driver: lê com pandas e envia ao Spark (executores não enxergam o disco do driver)
p1 = spark.createDataFrame(pd.read_csv("/home/hadoop/spark/parte1_contagens_ano_uf.csv"))

sp = (S.where(F.col("ano_inicio").between(ANO_MIN_PARTE1, ANO_MAX_PARTE1)).groupBy("ano_inicio", "uf")
      .agg(F.count("*").alias("linhas"), F.count(F.when(F.col("flag_exterior"), 1)).alias("exterior"),
           F.count(F.when(F.col("cod_municipio_ibge").isNull() & ~F.col("flag_exterior"), 1)).alias("sem_municipio_ibge"),
           F.count(F.when(F.col("flag_capital_outlier"), 1)).alias("capital_outlier"),
           F.count(F.when(F.col("flag_data_inconsistente"), 1)).alias("data_inconsistente"),
           F.count(F.when(F.col("porte_empresa").isNull(), 1)).alias("sem_porte"),
           F.count(F.when(F.col("cod_situacao_cadastral") == "08", 1)).alias("baixadas"),
           F.round(F.sum(F.when(~F.coalesce("flag_capital_outlier", F.lit(False)), F.col("capital_social"))), 2).alias("capital_total_sem_outlier")))
j = sp.alias("s").join(p1.alias("p"), ["ano_inicio", "uf"], "full_outer")
cols = ["linhas", "exterior", "sem_municipio_ibge", "capital_outlier", "data_inconsistente", "sem_porte", "baixadas"]
cond = F.lit(False)
for c in cols:
    cond = cond | (F.coalesce(F.col(f"s.{c}"), F.lit(-1)) != F.coalesce(F.col(f"p.{c}"), F.lit(-1)))
dif = j.where(cond)
n_dif = dif.count()
tot_s = sp.agg(F.sum("linhas")).first()[0]; tot_p = p1.agg(F.sum("linhas")).first()[0]
cap_s = sp.agg(F.sum("capital_total_sem_outlier")).first()[0]; cap_p = p1.agg(F.sum("capital_total_sem_outlier")).first()[0]
print("VALIDACAO total Spark 2015-2025:", tot_s, "| Parte 1:", tot_p, "| combinações (ano,UF) com diferença:", n_dif,
      "| capital total sem outlier Spark:", cap_s, "| Parte 1:", cap_p, flush=True)
if n_dif:
    dif.show(20, False)

tot_all = S.count()
por_ano = S.groupBy("ano_inicio").count().orderBy("ano_inicio").toPandas()
nulos = S.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in S.columns]).toPandas().T.rename(columns={0: "nulos"})
nulos["pct_nulos"] = (nulos["nulos"] / tot_all * 100).round(3)
npart = S.select("ano_inicio", "uf").distinct().count()
res = {"linhas_silver_total": tot_all, "linhas_2015_2025_spark": tot_s, "linhas_2015_2025_parte1": tot_p,
       "diferencas_ano_uf": n_dif, "capital_sem_outlier_spark": cap_s, "capital_sem_outlier_parte1": cap_p, "particoes_ano_uf": npart}
por_ano.to_csv("/tmp/silver_linhas_por_ano.csv", index=False); nulos.to_csv("/tmp/silver_nulos_por_coluna.csv")
json.dump(res, open("/tmp/silver_validacao.json", "w"), indent=1)
os.system("hdfs dfs -put -f /tmp/silver_validacao.json /tmp/silver_linhas_por_ano.csv /tmp/silver_nulos_por_coluna.csv /datalake/silver/_metadados/")
print("VALIDACAO_OK", json.dumps(res), flush=True); spark.stop()
