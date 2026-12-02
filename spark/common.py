"""Utilitários comuns dos jobs PySpark do projeto CNPJ (Parte 2)."""
import csv, os, time
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

LAKE = os.environ.get("LAKE", "hdfs://namenode:9000/datalake")     # raiz do data lake no HDFS
BRONZE, SILVER, GOLD = f"{LAKE}/bronze", f"{LAKE}/silver", f"{LAKE}/gold"
COMPETENCIA = "2026-10"
ANO_MIN_PARTE1, ANO_MAX_PARTE1 = 2015, 2025          # recorte da Parte 1 (usado só na conferência)

COLS_ESTAB = ["cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial", "nome_fantasia",
              "situacao_cadastral", "data_situacao_cadastral", "motivo_situacao_cadastral", "nome_cidade_exterior",
              "pais", "data_inicio_atividade", "cnae_fiscal_principal", "cnae_fiscal_secundaria", "tipo_logradouro",
              "logradouro", "numero", "complemento", "bairro", "cep", "uf", "municipio", "ddd1", "telefone1", "ddd2",
              "telefone2", "ddd_fax", "fax", "correio_eletronico", "situacao_especial", "data_situacao_especial"]
COLS_EMP = ["cnpj_basico", "razao_social", "natureza_juridica", "qualificacao_responsavel", "capital_social",
            "porte", "ente_federativo_responsavel"]
COLS_DOM = ["codigo", "descricao"]


def schema(cols):
    """Schema explícito (StructType): tudo texto na Bronze, como veio da fonte."""
    return StructType([StructField(c, StringType(), True) for c in cols])


def get_spark(nome, **conf):
    b = (SparkSession.builder.appName(nome)
         .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")  # ano_inicio continua texto
         .config("spark.sql.parquet.compression.codec", "zstd")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED"))
    for k, v in conf.items():
        b = b.config(k.replace("__", "."), v)
    return b.getOrCreate()


def ler_csv(spark, caminhos, cols, **opts):
    """CSV da Receita: sem cabeçalho, ';', aspas duplas escapadas com aspas, latin-1, quebras de linha em campos."""
    r = (spark.read.schema(schema(cols)).option("sep", ";").option("header", "false").option("quote", '"')
         .option("escape", '"').option("encoding", "ISO-8859-1").option("multiLine", "true")
         .option("mode", "PERMISSIVE"))
    for k, v in opts.items():
        r = r.option(k, v)
    return r.csv(caminhos)


class Metricas:
    """Acumula (etapa, tempo, linhas) e grava no CSV de resultados e/ou no log do job."""
    def __init__(self): self.t = {}
    def cronometro(self, nome):
        class _C:
            def __enter__(s): s.t0 = time.perf_counter(); return s
            def __exit__(s, *a): self.t[nome] = round(time.perf_counter() - s.t0, 2); print(f"[tempo] {nome}: {self.t[nome]} s", flush=True)
        return _C()


def hdfs_ls_bytes(spark, caminho):
    """Tamanho em bytes de um caminho do HDFS (via API Hadoop da JVM)."""
    jvm = spark._jvm; hconf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(caminho); fs = p.getFileSystem(hconf)
    return fs.getContentSummary(p).getLength()


def salvar_csv_local(linhas, caminho, campos):
    novo = not os.path.exists(caminho)
    with open(caminho, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=campos); (w.writeheader() if novo else None)
        for l in linhas: w.writerow({k: l.get(k, "") for k in campos})
