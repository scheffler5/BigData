"""GOLD: data warehouse (esquema estrela) + agregados, registrados no catálogo Spark (Hive metastore local, banco `gold`).

Processo de negócio: abertura/ciclo de vida de estabelecimentos (CNPJ).
Granularidade da fato: UM ESTABELECIMENTO (CNPJ de 14 dígitos) — uma linha por estabelecimento.
Dimensões: dim_tempo (papel início e situação), dim_geografia, dim_cnae, dim_situacao, dim_perfil.

spark-submit 03_gold.py
"""
import json, os
from pyspark.sql import functions as F, Window
from common import *

spark = (get_spark("03_gold", spark__sql__shuffle__partitions="96", spark__sql__catalogImplementation="hive",
                   spark__sql__warehouse__dir=f"{GOLD}/_warehouse",
                   spark__hadoop__javax__jdo__option__ConnectionURL="jdbc:derby:;databaseName=/data/landing/metastore_db;create=true"))
m = Metricas()
S = spark.read.parquet(f"{SILVER}/estabelecimentos")
mun = spark.read.parquet(f"{BRONZE}/ibge/municipios").withColumn("cod_municipio", F.col("cod_municipio").cast("long"))
pop = (spark.read.parquet(f"{BRONZE}/ibge/populacao").withColumn("cod_municipio", F.col("cod_municipio").cast("long"))
       .withColumn("ano", F.col("ano").cast("int")))
spark.sql("CREATE DATABASE IF NOT EXISTS gold")
def salvar(df, nome, particoes=None, descricao=""):
    w = df.write.mode("overwrite").format("parquet").option("path", f"{GOLD}/{nome}")
    if particoes: w = w.partitionBy(*particoes)
    with m.cronometro(nome): w.saveAsTable(f"gold.{nome}")
    spark.sql(f"ALTER TABLE gold.{nome} SET TBLPROPERTIES ('comment'='{descricao}')")

def sk(df, cols, nome_sk, inicio=1):
    """chave substituta estável: dense_rank sobre a chave natural ordenada."""
    return df.withColumn(nome_sk, F.dense_rank().over(Window.orderBy(*cols)) + (inicio - 1))

# ------------------------------------------------------------------ dimensões
dmin, dmax = S.agg(F.min("data_inicio_atividade"), F.max("data_inicio_atividade")).first()
ini, fim = f"{dmin.year}-01-01", f"{max(dmax.year, 2026)}-12-31"
dim_tempo = (spark.sql(f"SELECT explode(sequence(to_date('{ini}'), to_date('{fim}'), interval 1 day)) AS data")
    .select(F.date_format("data", "yyyyMMdd").cast("int").alias("sk_tempo"), "data", F.year("data").alias("ano"), F.month("data").alias("mes"),
            F.quarter("data").alias("trimestre"), F.when(F.month("data") <= 6, 1).otherwise(2).alias("semestre"),
            F.date_format("data", "yyyy-MM").alias("ano_mes"), F.dayofweek("data").alias("dia_semana_num"), F.dayofmonth("data").alias("dia")))
salvar(dim_tempo, "dim_tempo", descricao="Dimensão tempo (dia). Papéis: início de atividade e situação cadastral")

geo = (S.select("cod_municipio_ibge", "uf", "regiao", "municipio").where("cod_municipio_ibge IS NOT NULL").distinct()
       .join(F.broadcast(mun.select(F.col("cod_municipio").alias("cod_municipio_ibge"), "nome_uf", "cod_uf")), "cod_municipio_ibge", "left"))
extra = spark.createDataFrame([(None, "EX", "Exterior", "Exterior", "Exterior", None), (None, "NA", "Sem município IBGE", "Não identificada", "Sem município IBGE", None)],
                              "cod_municipio_ibge long, uf string, regiao string, municipio string, nome_uf string, cod_uf long")
# membro "município não identificado" de cada UF: herda a REGIÃO da própria UF (senão a UF se parte em duas linhas nos agregados)
uf_regiao = S.where("cod_municipio_ibge IS NOT NULL AND regiao IS NOT NULL").select("uf", "regiao").distinct()
extra_ufs = (S.where("cod_municipio_ibge IS NULL AND NOT flag_exterior").select("uf").distinct().join(uf_regiao, "uf", "left")
             .select(F.lit(None).cast("long").alias("cod_municipio_ibge"), "uf", F.coalesce("regiao", F.lit("Não identificada")).alias("regiao"),
                     F.lit("Município não identificado").alias("municipio"), F.col("uf").alias("nome_uf"), F.lit(None).cast("long").alias("cod_uf")))
dim_geografia = sk(geo.unionByName(extra.where("uf = 'EX'")).unionByName(extra_ufs), ["uf", "municipio", "cod_municipio_ibge"], "sk_geografia")
salvar(dim_geografia.select("sk_geografia", "cod_municipio_ibge", "municipio", "uf", "nome_uf", "regiao"), "dim_geografia",
       descricao="Dimensão geográfica (município IBGE, UF, região); membros especiais para exterior e município não identificado")

dim_cnae = sk(S.select("cnae_principal", "cnae_descricao", "cnae_divisao", "cnae_secao", "cnae_secao_nome").distinct(), ["cnae_principal"], "sk_cnae")
salvar(dim_cnae.select("sk_cnae", "cnae_principal", "cnae_descricao", "cnae_divisao", "cnae_secao", "cnae_secao_nome"), "dim_cnae",
       descricao="Dimensão atividade econômica (CNAE principal, divisão, seção)")

dim_situacao = sk(S.select("cod_situacao_cadastral", "situacao_cadastral", "cod_motivo_situacao", "motivo_situacao").distinct(),
                  ["cod_situacao_cadastral", "cod_motivo_situacao"], "sk_situacao")
salvar(dim_situacao.select("sk_situacao", "cod_situacao_cadastral", "situacao_cadastral", "cod_motivo_situacao", "motivo_situacao"), "dim_situacao",
       descricao="Dimensão situação cadastral e motivo")

dim_perfil = sk(S.select("tipo_estabelecimento", "porte_empresa", "cod_natureza_juridica", "natureza_juridica").distinct(),
                ["tipo_estabelecimento", "porte_empresa", "cod_natureza_juridica"], "sk_perfil")
salvar(dim_perfil.select("sk_perfil", "tipo_estabelecimento", "porte_empresa", "cod_natureza_juridica", "natureza_juridica"), "dim_perfil",
       descricao="Dimensão perfil da empresa: matriz/filial, porte, natureza jurídica")

# ------------------------------------------------------------------ fato (junta pelas chaves naturais; nulos casam com null-safe <=>)
g = dim_geografia.select("sk_geografia", F.col("cod_municipio_ibge").alias("g_mun"), F.col("uf").alias("g_uf"))
f = (S.withColumn("g_key_uf", F.when(F.col("flag_exterior"), "EX").otherwise(F.col("uf")))
     .join(F.broadcast(g), (S.cod_municipio_ibge.eqNullSafe(g.g_mun)) & (F.col("g_key_uf") == g.g_uf), "left")
     .join(F.broadcast(dim_cnae.select("sk_cnae", "cnae_principal")), "cnae_principal", "left")
     .join(F.broadcast(dim_situacao.select("sk_situacao", F.col("cod_situacao_cadastral").alias("d_sit"), F.col("cod_motivo_situacao").alias("d_mot"))),
           (S.cod_situacao_cadastral == F.col("d_sit")) & S.cod_motivo_situacao.eqNullSafe(F.col("d_mot")), "left")   # motivo pode ser nulo
     .join(F.broadcast(dim_perfil.select("sk_perfil", "tipo_estabelecimento", "porte_empresa", "cod_natureza_juridica")),
           S.tipo_estabelecimento.eqNullSafe(dim_perfil.tipo_estabelecimento) & S.porte_empresa.eqNullSafe(dim_perfil.porte_empresa)
           & S.cod_natureza_juridica.eqNullSafe(dim_perfil.cod_natureza_juridica), "left"))
fato = f.select("cnpj", "cnpj_basico",
    F.date_format("data_inicio_atividade", "yyyyMMdd").cast("int").alias("sk_tempo_inicio"),
    F.date_format("data_situacao_cadastral", "yyyyMMdd").cast("int").alias("sk_tempo_situacao"),
    "sk_geografia", "sk_cnae", "sk_situacao", "sk_perfil",
    F.lit(1).cast("smallint").alias("qtd_estabelecimentos"),
    F.col("capital_social").alias("capital_social_empresa"),
    "dias_ate_baixa", F.col("flag_baixada_com_data").alias("flag_baixada"), "flag_capital_outlier", "flag_data_inconsistente",
    F.col("ano_inicio"), F.col("uf").alias("uf_particao"))
salvar(fato, "fact_estabelecimento", ["ano_inicio"],
       "Fato: 1 linha por estabelecimento. qtd_estabelecimentos aditiva; capital_social_empresa NAO aditiva (repete por estabelecimento da mesma empresa); dias_ate_baixa semi-aditiva (media)")

# ------------------------------------------------------------------ população (fato auxiliar para taxas) e agregados
fp = pop.join(F.broadcast(mun.select("cod_municipio", "uf", "regiao")), "cod_municipio")
salvar(fp.select("cod_municipio", "uf", "regiao", "ano", "populacao", "fonte_populacao"), "fact_populacao_municipio_ano",
       descricao="População residente por município e ano (IBGE; 2023 interpolada)")

T, GE, CN, SI, PE = (spark.table(f"gold.{n}") for n in ["dim_tempo", "dim_geografia", "dim_cnae", "dim_situacao", "dim_perfil"])
FT = spark.table("gold.fact_estabelecimento"); POP = spark.table("gold.fact_populacao_municipio_ano")
tin = T.select(F.col("sk_tempo").alias("sk_tempo_inicio"), F.col("ano").alias("ano"), F.col("mes").alias("mes"), "ano_mes")
popuf = POP.groupBy("uf", "ano").agg(F.sum("populacao").alias("populacao"))

agg1 = (FT.join(tin, "sk_tempo_inicio").join(GE.select("sk_geografia", "uf", "regiao"), "sk_geografia").where("uf NOT IN ('EX')")
        .groupBy("uf", "regiao", "ano", "mes", "ano_mes").agg(F.count("*").alias("aberturas"), F.count(F.when(F.col("flag_baixada"), 1)).alias("baixadas")))
salvar(agg1, "agg_aberturas_uf_mes", descricao="Aberturas e baixas por UF e mês")
agg2 = (agg1.groupBy("uf", "regiao", "ano").agg(F.sum("aberturas").alias("aberturas"), F.sum("baixadas").alias("baixadas"))
        .join(popuf, ["uf", "ano"], "left").withColumn("aberturas_por_100mil", F.col("aberturas") * 100000.0 / F.col("populacao")))
salvar(agg2, "agg_aberturas_uf_ano_taxa", descricao="Aberturas por UF/ano e taxa por 100 mil habitantes (2015-2025)")
agg3 = (FT.join(tin.select("sk_tempo_inicio", "ano"), "sk_tempo_inicio").join(CN.select("sk_cnae", "cnae_secao", "cnae_secao_nome"), "sk_cnae")
        .groupBy("ano", "cnae_secao", "cnae_secao_nome").agg(F.count("*").alias("aberturas")))
salvar(agg3, "agg_setor_ano", descricao="Aberturas por seção CNAE e ano")
agg4 = (FT.join(tin.select("sk_tempo_inicio", "ano"), "sk_tempo_inicio").join(PE.select("sk_perfil", "porte_empresa"), "sk_perfil")
        .groupBy("ano", "porte_empresa").agg(F.count("*").alias("estabelecimentos"), F.count(F.when(F.col("flag_baixada"), 1)).alias("baixados"),
                                              F.expr("percentile_approx(dias_ate_baixa, 0.5)").alias("mediana_dias_ate_baixa")))
salvar(agg4, "agg_sobrevivencia_coorte", descricao="Estabelecimentos baixados por coorte (ano de início) e porte")
agg5 = (FT.join(tin.select("sk_tempo_inicio", "ano"), "sk_tempo_inicio").join(GE.select("sk_geografia", "cod_municipio_ibge", "municipio", "uf"), "sk_geografia")
        .where("cod_municipio_ibge IS NOT NULL").groupBy("cod_municipio_ibge", "municipio", "uf", "ano").agg(F.count("*").alias("aberturas"))
        .join(POP.select(F.col("cod_municipio").alias("cod_municipio_ibge"), "ano", "populacao"), ["cod_municipio_ibge", "ano"], "left")
        .withColumn("aberturas_por_100mil", F.col("aberturas") * 100000.0 / F.col("populacao")))
salvar(agg5, "agg_aberturas_municipio_ano", descricao="Aberturas por município e ano com taxa por 100 mil habitantes")

res = {n: spark.table(f"gold.{n}").count() for n in ["dim_tempo", "dim_geografia", "dim_cnae", "dim_situacao", "dim_perfil", "fact_estabelecimento",
        "fact_populacao_municipio_ano", "agg_aberturas_uf_mes", "agg_aberturas_uf_ano_taxa", "agg_setor_ano", "agg_sobrevivencia_coorte", "agg_aberturas_municipio_ano"]}
orf = FT.join(T.select(F.col("sk_tempo").alias("sk_tempo_inicio")), "sk_tempo_inicio", "left_anti").count()
res["fato_sem_dim_tempo"] = orf
for chv, dm in [("sk_geografia", "dim_geografia"), ("sk_cnae", "dim_cnae"), ("sk_situacao", "dim_situacao"), ("sk_perfil", "dim_perfil")]:
    res[f"fato_sem_{dm}"] = FT.where(F.col(chv).isNull()).count()
res["tempos_s"] = m.t
json.dump(res, open("/tmp/gold_resumo.json", "w"), indent=1, default=str)
os.system("hdfs dfs -mkdir -p /datalake/gold/_metadados && hdfs dfs -put -f /tmp/gold_resumo.json /datalake/gold/_metadados/")
print("GOLD_OK", json.dumps(res, default=str), flush=True); spark.stop()
