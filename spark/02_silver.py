"""SILVER: reescreve em PySpark todas as regras do log de limpeza da Parte 1 (src/limpeza.py).

  - tipagem (datas, capital), decodificação (situação, motivo, CNAE, natureza, porte, seção CNAE)
  - duplicados (janela), inválidos, flags de outliers e inconsistências
  - integração IBGE (município RFB -> IBGE por UF + nome normalizado) com BROADCAST JOIN das tabelas pequenas
  - Silver em Parquet particionado por ano_inicio e uf

Diferença para a Parte 1: a Silver cobre TODOS os anos da base (a Parte 1 usou 2015–2025). Para 2015–2025
os totais devem ser idênticos (conferência em 02b_validar_silver.py).

spark-submit 02_silver.py
"""
import json
from pyspark.sql import functions as F, Window
from common import *

spark = get_spark("02_silver", spark__sql__shuffle__partitions="96", spark__sql__sources__partitionOverwriteMode="dynamic"); m = Metricas()
SECOES = [("A", "Agricultura, pecuária e pesca", 1, 3), ("B", "Indústrias extrativas", 5, 9), ("C", "Indústrias de transformação", 10, 33),
          ("D", "Eletricidade e gás", 35, 35), ("E", "Água, esgoto e resíduos", 36, 39), ("F", "Construção", 41, 43),
          ("G", "Comércio e reparação de veículos", 45, 47), ("H", "Transporte e armazenagem", 49, 53), ("I", "Alojamento e alimentação", 55, 56),
          ("J", "Informação e comunicação", 58, 63), ("K", "Financeiras e seguros", 64, 66), ("L", "Atividades imobiliárias", 68, 68),
          ("M", "Profissionais, científicas e técnicas", 69, 75), ("N", "Administrativas e complementares", 77, 82), ("O", "Administração pública", 84, 84),
          ("P", "Educação", 85, 85), ("Q", "Saúde humana e serviços sociais", 86, 88), ("R", "Artes, cultura e esporte", 90, 93),
          ("S", "Outros serviços", 94, 96), ("T", "Serviços domésticos", 97, 97), ("U", "Organismos internacionais", 99, 99)]
SIT = {"01": "Nula", "02": "Ativa", "03": "Suspensa", "04": "Inapta", "08": "Baixada"}
PORTE = {"00": "Não informado", "01": "Microempresa", "03": "Empresa de pequeno porte", "05": "Demais"}
CAPITAL_OUTLIER = 1_000_000_000
COMP = COMPETENCIA.replace("-", "") + "31"
ACENTOS_DE, ACENTOS_PARA = "ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑ", "AAAAAEEEEIIIIOOOOOUUUUCN"
def norm(c):  # nome normalizado: maiúsculas, sem acento, só [A-Z0-9]
    return F.regexp_replace(F.translate(F.upper(c), ACENTOS_DE, ACENTOS_PARA), "[^A-Z0-9]", "")

log = []
def reg(problema, decisao, justificativa, afetadas, antes=None, depois=None):
    log.append({"problema": problema, "decisao": decisao, "justificativa": justificativa, "linhas_afetadas": int(afetadas),
                "linhas_antes": antes, "linhas_depois": depois}); print(f"  - {problema}: {int(afetadas):,}", flush=True)

est = spark.read.parquet(f"{BRONZE}/estabelecimentos")
emp = spark.read.parquet(f"{BRONZE}/empresas")
dom = lambda n: spark.read.parquet(f"{BRONZE}/dominios/{n}")
ibge_mun = spark.read.parquet(f"{BRONZE}/ibge/municipios")
bc = F.broadcast

# ------------------------------------------------------------- diagnóstico na bronze (uma passada)
with m.cronometro("silver_diagnostico"):
    d = est.agg(
        F.count("*").alias("n"),
        F.count(F.when(F.col("data_situacao_cadastral").isNull() | F.col("data_situacao_cadastral").isin("0", "00000000", ""), 1)).alias("dt_sit_zero"),
        F.count(F.when(F.to_date("data_inicio_atividade", "yyyyMMdd").isNull(), 1)).alias("dt_ini_inv"),
        F.count(F.when(F.col("uf") == "EX", 1)).alias("exterior"),
        F.count(F.when((F.col("data_situacao_cadastral") < F.col("data_inicio_atividade")) & ~F.col("data_situacao_cadastral").isin("0", "00000000", ""), 1)).alias("dt_incons"),
        F.count(F.when(~F.col("situacao_cadastral").isin(*SIT) | ~F.col("identificador_matriz_filial").isin("1", "2"), 1)).alias("cod_inv"),
        F.count(F.when(F.col("cnae_fiscal_principal").isNull() | F.col("cnae_fiscal_principal").isin("", "0", "0000000"), 1)).alias("cnae_aus"),
        F.count(F.when(F.col("nome_fantasia").isNull() | (F.col("nome_fantasia") == ""), 1)).alias("nf_vazio")).first()
    chaves = est.select("cnpj_basico", "cnpj_ordem", "cnpj_dv").distinct().count()
n0 = d["n"]; dup = n0 - chaves

# ------------------------------------------------------------- tabelas auxiliares (pequenas -> broadcast)
sit_map = spark.createDataFrame(list(SIT.items()), ["cod_situacao_cadastral", "situacao_cadastral"])
porte_map = spark.createDataFrame(list(PORTE.items()), ["cod_porte", "porte_empresa"])
secao = F.lit(None).cast("string"); secao_nome = F.lit(None).cast("string"); div = F.col("cnae_divisao")
for s, nome, a, b in reversed(SECOES):
    cond = div.between(a, b); secao = F.when(cond, s).otherwise(secao); secao_nome = F.when(cond, nome).otherwise(secao_nome)
mun_rfb = dom("municipios").select(F.col("codigo").alias("cod_municipio_rfb"), F.col("descricao").alias("municipio_rfb"), norm("descricao").alias("chave"))
mun_ibge = ibge_mun.select(F.col("cod_municipio").cast("long").alias("cod_municipio_ibge"), F.col("uf").alias("uf_ibge"),
                           F.col("nome_municipio"), "regiao", norm("nome_municipio").alias("chave_ibge"))
# Empresas sem repetição de cnpj_basico, materializada UMA vez (evita refazer o shuffle de 70 M linhas a cada faixa de anos).
# Só as chaves repetidas (1 na fonte) passam por agregação; as demais seguem sem shuffle pesado.
AUX = f"{SILVER}/_aux/empresas_dedup"
jvm_fs = spark._jvm.org.apache.hadoop.fs.Path(AUX).getFileSystem(spark._jsc.hadoopConfiguration())
if not jvm_fs.exists(spark._jvm.org.apache.hadoop.fs.Path(AUX)):
    with m.cronometro("silver_empresas_dedup"):
        cap = emp.select("cnpj_basico", "natureza_juridica", "porte",
                         F.regexp_replace("capital_social", ",", ".").cast("double").alias("capital"))
        repet = cap.groupBy("cnpj_basico").count().where("count > 1").select("cnpj_basico").cache()
        print("chaves repetidas em Empresas:", repet.count(), flush=True)
        unicos = cap.join(F.broadcast(repet), "cnpj_basico", "left_anti")
        dups = (cap.join(F.broadcast(repet), "cnpj_basico", "left_semi").groupBy("cnpj_basico")
                .agg(F.expr("min_by(natureza_juridica, cast(natureza_juridica = '0000' as int))").alias("natureza_juridica"),
                     F.max("capital").alias("capital"), F.expr("min_by(porte, cast(porte is null as int))").alias("porte")))  # prefere porte informado
        (unicos.select("cnpj_basico", "natureza_juridica", "porte", "capital").unionByName(dups.select("cnpj_basico", "natureza_juridica", "porte", "capital"))
         .select("cnpj_basico", F.col("natureza_juridica").alias("cod_natureza_juridica"), F.col("capital").alias("capital_social"),
                 F.col("porte").alias("cod_porte"), F.lit(True).alias("_tem_empresa"))
         .write.mode("overwrite").parquet(AUX))
emp1 = spark.read.parquet(AUX)

# ------------------------------------------------------------- transformação
FAIXAS = [(0, 1999), (2000, 2009), (2010, 2014)] + [(y, y) for y in range(2015, 2027)] + [(2027, 9999)]
_P = spark._jvm.org.apache.hadoop.fs.Path
MARCAS = f"{SILVER}/_faixas_ok"
def faixa_ok(ini, fim): return jvm_fs.exists(_P(f"{MARCAS}/{ini}_{fim}"))
def marcar(ini, fim): jvm_fs.mkdirs(_P(f"{MARCAS}/{ini}_{fim}"))
for ini, fim in FAIXAS:
  if faixa_ok(ini, fim):
    print(f"faixa {ini}-{fim} já concluída: pulando", flush=True); continue
  with m.cronometro(f"silver_{ini}_{fim}"):
      base = (est.where(F.col("ano_inicio").cast("int").between(ini, fim)).select("cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial", "situacao_cadastral", "motivo_situacao_cadastral",
                         "cnae_fiscal_principal", "uf", "municipio", "nome_fantasia", "correio_eletronico", "data_inicio_atividade",
                         "data_situacao_cadastral", F.col("ano_inicio").cast("int").alias("ano_inicio"))
              .where(F.col("situacao_cadastral").isin(*SIT) & F.col("identificador_matriz_filial").isin("1", "2"))
              .withColumnRenamed("situacao_cadastral", "_sit")
              .withColumn("dt_inicio", F.to_date("data_inicio_atividade", "yyyyMMdd"))
              .withColumn("dt_situacao", F.when(F.col("data_situacao_cadastral").isNull() | F.col("data_situacao_cadastral").isin("0", "00000000", ""), None)
                                           .otherwise(F.to_date("data_situacao_cadastral", "yyyyMMdd")))
              .where(F.col("dt_inicio").isNotNull()))
      # duplicados: só as chaves repetidas passam pela janela (mantém o registro com a data de situação mais recente)
      chave = ["cnpj_basico", "cnpj_ordem", "cnpj_dv"]
      if dup > 0:
          repetidas = base.groupBy(*chave).count().where("count > 1").select(*chave)
          so_dups = base.join(F.broadcast(repetidas), chave, "left_semi")
          w = Window.partitionBy(*chave).orderBy(F.col("dt_situacao").desc_nulls_last())
          base = base.join(F.broadcast(repetidas), chave, "left_anti").unionByName(
              so_dups.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn"))
      t = (base.join(bc(sit_map), base["_sit"] == sit_map.cod_situacao_cadastral, "left").drop("_sit")
           .join(bc(dom("motivos").select(F.col("codigo").alias("cod_motivo_situacao"), F.col("descricao").alias("motivo_situacao"))),
                 F.col("motivo_situacao_cadastral") == F.col("cod_motivo_situacao"), "left").drop("motivo_situacao_cadastral")
           .join(bc(dom("cnaes").select(F.col("codigo").alias("cnae_principal"), F.col("descricao").alias("cnae_descricao"))),
                 F.col("cnae_fiscal_principal") == F.col("cnae_principal"), "left").drop("cnae_fiscal_principal")
           .join(bc(mun_rfb), F.col("municipio") == mun_rfb.cod_municipio_rfb, "left")
           .join(bc(mun_ibge), (F.col("uf") == mun_ibge.uf_ibge) & (mun_rfb.chave == mun_ibge.chave_ibge), "left")
           .join(emp1, "cnpj_basico", "left")
           .join(bc(dom("naturezas").select(F.col("codigo").alias("cod_natureza_juridica"), F.col("descricao").alias("natureza_juridica"))),
                 "cod_natureza_juridica", "left")
           .join(bc(porte_map), "cod_porte", "left"))
      t = (t.withColumn("cnae_divisao", F.substring("cnae_principal", 1, 2).cast("smallint"))
            .select(
              F.concat("cnpj_basico", "cnpj_ordem", "cnpj_dv").alias("cnpj"), "cnpj_basico",
              F.when(F.col("identificador_matriz_filial") == "1", "Matriz").otherwise("Filial").alias("tipo_estabelecimento"),
              "cod_situacao_cadastral", "situacao_cadastral", F.col("dt_situacao").alias("data_situacao_cadastral"),
              "cod_motivo_situacao", "motivo_situacao", F.col("dt_inicio").alias("data_inicio_atividade"),
              F.month("dt_inicio").alias("mes_inicio"), F.date_format("dt_inicio", "yyyy-MM").alias("ano_mes_inicio"),
              "cnae_principal", "cnae_descricao", "cnae_divisao", secao.alias("cnae_secao"), secao_nome.alias("cnae_secao_nome"),
              F.col("uf"), F.coalesce(F.col("regiao"), F.when(F.col("uf") == "EX", "Exterior")).alias("regiao"),
              "cod_municipio_ibge", F.coalesce(F.col("nome_municipio"), F.col("municipio_rfb")).alias("municipio"),
              (F.coalesce("nome_fantasia", F.lit("")) != "").alias("tem_nome_fantasia"),
              (F.coalesce("correio_eletronico", F.lit("")) != "").alias("tem_email"),
              (F.col("uf") == "EX").alias("flag_exterior"),
              (F.col("dt_situacao").isNotNull() & (F.col("dt_situacao") < F.col("dt_inicio"))).alias("flag_data_inconsistente"),
              (F.col("dt_situacao").isNotNull() & (F.col("dt_situacao") >= F.col("dt_inicio")) & (F.col("cod_situacao_cadastral") == "08")).alias("flag_baixada_com_data"),
              F.when((F.col("cod_situacao_cadastral") == "08") & (F.col("dt_situacao") >= F.col("dt_inicio")),
                     F.datediff("dt_situacao", "dt_inicio")).alias("dias_ate_baixa"),
              "natureza_juridica", "cod_natureza_juridica", "porte_empresa", "capital_social",
              (F.col("capital_social") > CAPITAL_OUTLIER).alias("flag_capital_outlier"),
              F.col("_tem_empresa").isNull().alias("flag_sem_empresa"),
              "ano_inicio"))
      (t.repartition("ano_inicio", "uf").write.mode("overwrite").partitionBy("ano_inicio", "uf").parquet(f"{SILVER}/estabelecimentos"))
      marcar(ini, fim)
# (marcação por faixa feita dentro do laço)
# ------------------------------------------------------------- medição dos efeitos + log
S = spark.read.parquet(f"{SILVER}/estabelecimentos")
with m.cronometro("silver_medicao"):
    r = S.agg(F.count("*").alias("n1"), F.count(F.when(F.col("flag_sem_empresa"), 1)).alias("sem_emp"),
              F.count(F.when(F.col("cod_municipio_ibge").isNull() & ~F.col("flag_exterior"), 1)).alias("sem_mun"),
              F.count(F.when(F.col("flag_data_inconsistente"), 1)).alias("incons"),
              F.count(F.when(F.col("flag_capital_outlier"), 1)).alias("cap_out"),
              F.count(F.when(F.col("porte_empresa").isNull(), 1)).alias("sem_porte"),
              F.count(F.when(F.col("cnae_secao").isNull(), 1)).alias("sem_secao")).first()
n1 = r["n1"]
reg("Colunas com tipos inadequados (tudo texto)", "Converter datas para DATE, capital_social para DOUBLE, divisão CNAE para SMALLINT; snake_case", "Tipos corretos reduzem memória e permitem operações de data/numéricas", n0, n0, n0)
reg("Data de situação cadastral ausente ou zerada ('00000000')", "Converter para NULL", "Zero não é data", d["dt_sit_zero"], n0, n0)
reg("Data de início inválida/impossível", "Remover o registro", "Sem data de início não há análise temporal", d["dt_ini_inv"], n0, n0 - d["dt_ini_inv"])
reg("Códigos fora do domínio (situação / matriz-filial)", "Remover o registro", "Código não existe no dicionário", d["cod_inv"], n0, None)
reg("Duplicados pela chave CNPJ completo", "Manter 1 registro (mais recente por data de situação) — função de janela", "O CNPJ de 14 dígitos identifica unicamente um estabelecimento", dup, n0, chaves)
reg("Data de situação anterior ao início da atividade", "Manter e marcar (flag_data_inconsistente)", "Remover viesaria a série de baixas", r["incons"])
reg("Estabelecimentos no exterior (UF = 'EX')", "Manter com flag_exterior; fora de taxas/mapa", "Sem município IBGE nem população", d["exterior"])
reg("Campos de contato/endereço detalhado e razão social", "Descartar colunas; manter indicadores tem_email / tem_nome_fantasia", "Dados pessoais (LGPD), alta cardinalidade e mojibake", 0)
reg("Nome fantasia ausente", "Substituir por indicador booleano", "Ausência é informativa", d["nf_vazio"])
reg("CNAE principal ausente/zerado", "Manter com seção nula", "Evita descartar registros válidos", d["cnae_aus"])
reg("Município RFB sem correspondência com IBGE (UF + nome normalizado)", "Manter com cod_municipio_ibge nulo (BROADCAST JOIN)", "Códigos RFB diferem do IBGE", r["sem_mun"], n1, n1)
reg("Estabelecimentos sem registro na tabela Empresas", "Manter com flag_sem_empresa", "Descartar perderia aberturas reais", r["sem_emp"], n1, n1)
reg(f"Capital social extremo (> R$ {CAPITAL_OUTLIER:,})".replace(",", "."), "Marcar com flag_capital_outlier (valor mantido)", "Podem ser grandes empresas ou erro de digitação", r["cap_out"])
reg("Porte da empresa sem correspondência", "Manter nulo", "Depende da integração com Empresas", r["sem_porte"])
reg("Seção CNAE não derivável", "Manter nulo", "Evita inventar classificação", r["sem_secao"])
reg("Total tratado", "Gravar Silver particionada por ano_inicio/uf", "Base para o Gold", 0, n0, n1)
import pandas as pd
pd.DataFrame(log).to_csv("/tmp/log_limpeza_spark.csv", index=False)
json.dump({"bronze_linhas": n0, "silver_linhas": n1, "tempos_s": m.t, "bytes_silver": hdfs_ls_bytes(spark, f"{SILVER}/estabelecimentos")}, open("/tmp/silver_resumo.json", "w"), indent=1)
import os
os.system("hdfs dfs -mkdir -p /datalake/silver/_metadados && hdfs dfs -put -f /tmp/log_limpeza_spark.csv /tmp/silver_resumo.json /datalake/silver/_metadados/")
print("SILVER_OK", n0, n1, m.t, flush=True); spark.stop()
