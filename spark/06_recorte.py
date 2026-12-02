"""RECORTE da camada de serviço (Supabase + MongoDB Atlas): mesmo subconjunto nos dois bancos.

Fato: amostra proporcional de 1,0% dos estabelecimentos abertos em 2015-2025, escolhida por hash determinístico do CNPJ
(estratificada por construção: mantém a proporção de cada ano x UF). Dimensões e agregados: COMPLETOS (agregados calculados sobre a base inteira).
Cria o banco `gold_recorte` no catálogo Spark (mesmas tabelas/nomes da Gold) para que as 10 consultas rodem no MESMO recorte e os
resultados possam ser comparados com Supabase e MongoDB. Exporta Parquet (1 arquivo por tabela) para /datalake/gold_recorte/_export.

spark-submit 06_recorte.py [--por-mil 15]
"""
import argparse, json, os
from pyspark.sql import functions as F
from common import *

ap = argparse.ArgumentParser(); ap.add_argument("--por-mil", type=int, default=10); a = ap.parse_args()
spark = get_spark("06_recorte", spark__sql__shuffle__partitions="64", spark__sql__catalogImplementation="hive",
                  spark__sql__warehouse__dir=f"{GOLD}/_warehouse",
                  spark__hadoop__javax__jdo__option__ConnectionURL="jdbc:derby:;databaseName=/data/landing/metastore_db;create=true")
R = f"{LAKE}/gold_recorte"; EXP = f"{R}/_export"
spark.sql("CREATE DATABASE IF NOT EXISTS gold_recorte")
T = lambda n: spark.table(f"gold.{n}")
res = {"por_mil": a.por_mil}

fato = (T("fact_estabelecimento").where((F.col("ano_inicio").cast("int").between(2015, 2025)) & (F.abs(F.hash("cnpj")) % 1000 < a.por_mil)))
(fato.write.mode("overwrite").format("parquet").option("path", f"{R}/fact_estabelecimento").partitionBy("ano_inicio").saveAsTable("gold_recorte.fact_estabelecimento"))
for n in ["dim_tempo", "dim_geografia", "dim_cnae", "dim_situacao", "dim_perfil", "fact_populacao_municipio_ano", "agg_aberturas_uf_mes",
          "agg_aberturas_uf_ano_taxa", "agg_setor_ano", "agg_sobrevivencia_coorte", "agg_aberturas_municipio_ano"]:
    T(n).write.mode("overwrite").format("parquet").option("path", f"{R}/{n}").saveAsTable(f"gold_recorte.{n}")
FR = spark.table("gold_recorte.fact_estabelecimento")
res["fato_recorte_linhas"] = FR.count()
res["fato_total_2015_2025"] = T("fact_estabelecimento").where(F.col("ano_inicio").cast("int").between(2015, 2025)).count()

# --- exportação: 1 arquivo Parquet por tabela (fato sem partição) ----------------------------------------------
def exportar(df, nome): df.coalesce(1).write.mode("overwrite").parquet(f"{EXP}/{nome}")
exportar(FR.drop("uf_particao").withColumn("ano_inicio", F.col("ano_inicio").cast("int")), "fact_estabelecimento")
for n in ["dim_tempo", "dim_geografia", "dim_cnae", "dim_situacao", "dim_perfil", "fact_populacao_municipio_ano", "agg_aberturas_uf_mes",
          "agg_aberturas_uf_ano_taxa", "agg_setor_ano", "agg_sobrevivencia_coorte", "agg_aberturas_municipio_ano"]:
    exportar(spark.table(f"gold_recorte.{n}"), n)
# fato desnormalizada (documentos do MongoDB): atributos das dimensões embutidos
t = spark.table("gold_recorte.dim_tempo").select(F.col("sk_tempo").alias("sk_tempo_inicio"), F.col("data").alias("t_data"), F.col("ano").alias("t_ano"),
                                                  F.col("mes").alias("t_mes"), F.col("ano_mes").alias("t_ano_mes"))
g = spark.table("gold_recorte.dim_geografia"); c = spark.table("gold_recorte.dim_cnae")
s = spark.table("gold_recorte.dim_situacao"); p = spark.table("gold_recorte.dim_perfil")
den = (FR.join(F.broadcast(t), "sk_tempo_inicio", "left").join(F.broadcast(g), "sk_geografia", "left").join(F.broadcast(c), "sk_cnae", "left")
       .join(F.broadcast(s), "sk_situacao", "left").join(F.broadcast(p), "sk_perfil", "left")
       .select("cnpj", "cnpj_basico",
               F.struct(F.col("t_data").cast("string").alias("data"), F.col("t_ano").alias("ano"), F.col("t_mes").alias("mes"), F.col("t_ano_mes").alias("ano_mes")).alias("tempo"),
               F.struct("cod_municipio_ibge", "municipio", "uf", "nome_uf", "regiao").alias("local"),
               F.struct("cnae_principal", "cnae_descricao", "cnae_divisao", "cnae_secao", "cnae_secao_nome").alias("cnae"),
               F.struct("cod_situacao_cadastral", "situacao_cadastral", "cod_motivo_situacao", "motivo_situacao").alias("situacao"),
               F.struct("tipo_estabelecimento", "porte_empresa", "cod_natureza_juridica", "natureza_juridica").alias("perfil"),
               F.col("qtd_estabelecimentos"), F.col("capital_social_empresa"), F.col("dias_ate_baixa"), "flag_baixada", "flag_capital_outlier"))
exportar(den, "estabelecimentos_denorm")
res["denorm_linhas"] = den.count()
json.dump(res, open("/tmp/recorte_resumo.json", "w"), indent=1)
os.system("hdfs dfs -put -f /tmp/recorte_resumo.json /datalake/gold_recorte/ && hdfs dfs -du -s -h /datalake/gold_recorte/_export")
print("RECORTE_OK", json.dumps(res), flush=True); spark.stop()
