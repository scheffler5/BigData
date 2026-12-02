"""BRONZE: CSV extraídos da Receita -> Parquet no HDFS particionado por ano, sem alterar os valores.
Acrescenta apenas metadados de ingestão (_arquivo_origem, _data_ingestao).

spark-submit 01_bronze.py [--so Estabelecimentos9,Empresas9] [--apagar-staging]
"""
import argparse, json, os, time
from pyspark.sql import functions as F
from common import *

ap = argparse.ArgumentParser(); ap.add_argument("--so", default=""); ap.add_argument("--apagar-staging", action="store_true")
ap.add_argument("--pular-comparacao", action="store_true"); a = ap.parse_args()
spark = get_spark("01_bronze"); m = Metricas(); STG = f"{BRONZE}/_staging_csv"
sel = lambda prefixo: [f"{STG}/{prefixo}{i}.csv" for i in range(10) if not a.so or f"{prefixo}{i}" in a.so.split(",")]
resumo = {}

# ---- (1) schema explícito x inferência automática (arquivo pequeno de Empresas)
if not a.pular_comparacao:
    alvo = f"{STG}/Empresas9.csv"
    base = dict(sep=";", quote='"', escape='"', encoding="ISO-8859-1", multiLine="true")
    with m.cronometro("empresas9_schema_explicito"):
        n1 = ler_csv(spark, alvo, COLS_EMP).count()
    with m.cronometro("empresas9_inferSchema"):
        di = spark.read.options(**base).option("inferSchema", "true").csv(alvo); n2 = di.count()
    resumo["schema_vs_inferencia"] = {"linhas_explicito": n1, "linhas_inferido": n2,
        "tipos_inferidos": {c: t for c, t in di.dtypes}, "segundos_explicito": m.t["empresas9_schema_explicito"],
        "segundos_inferencia": m.t["empresas9_inferSchema"]}
    print("tipos inferidos (cnpj_basico perde zeros à esquerda):", di.dtypes[:3], flush=True)

ing = F.current_timestamp()
def com_meta(df): return (df.withColumn("_arquivo_origem", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
                            .withColumn("_data_ingestao", ing))

# ---- (2) Estabelecimentos -> Parquet particionado por ano de início
es = sel("Estabelecimentos")
if es:
    with m.cronometro("bronze_estabelecimentos"):
        df = ler_csv(spark, es, COLS_ESTAB)
        ano = F.when(F.col("data_inicio_atividade").rlike(r"^\d{4}"), F.substring("data_inicio_atividade", 1, 4)).otherwise(F.lit("0000"))
        com_meta(df).withColumn("ano_inicio", ano).write.mode("overwrite").partitionBy("ano_inicio").parquet(f"{BRONZE}/estabelecimentos")
    resumo["estabelecimentos_linhas"] = spark.read.parquet(f"{BRONZE}/estabelecimentos").count()
# ---- (3) Empresas e tabelas de domínio
em = sel("Empresas")
if em:
    with m.cronometro("bronze_empresas"):
        com_meta(ler_csv(spark, em, COLS_EMP)).write.mode("overwrite").parquet(f"{BRONZE}/empresas")
    resumo["empresas_linhas"] = spark.read.parquet(f"{BRONZE}/empresas").count()
if not a.so:
    for d in ["Cnaes", "Motivos", "Municipios", "Naturezas", "Paises", "Qualificacoes"]:
        com_meta(ler_csv(spark, f"{STG}/{d}.csv", COLS_DOM)).write.mode("overwrite").parquet(f"{BRONZE}/dominios/{d.lower()}")
resumo["tempos_s"] = m.t
resumo["bytes_parquet"] = {t: hdfs_ls_bytes(spark, f"{BRONZE}/{t}") for t in ["estabelecimentos", "empresas"] if (t == "estabelecimentos" and es) or (t == "empresas" and em)}
print("RESUMO_BRONZE", json.dumps(resumo, ensure_ascii=False), flush=True)
open("/tmp/bronze_resumo.json", "w").write(json.dumps(resumo, ensure_ascii=False, indent=1))
os.system("hdfs dfs -mkdir -p /datalake/bronze/_metadados && hdfs dfs -put -f /tmp/bronze_resumo.json /datalake/bronze/_metadados/")
if a.apagar_staging:
    os.system(f"hdfs dfs -rm -r -skipTrash {STG}")
spark.stop()
