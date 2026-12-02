"""Gera e executa os notebooks da Parte 2 (01_ingestao ... 06_visualizacoes) a partir dos artefatos medidos.
Cada notebook explica o passo em markdown e lê/valida os resultados gravados pelos jobs (Spark no servidor, cargas nos bancos).
    python src/build_notebooks_p2.py [--executar]
"""
import sys
from pathlib import Path
import nbformat as nbf

RAIZ = Path(__file__).resolve().parents[1]; NB = RAIZ / "notebooks"; NB.mkdir(exist_ok=True)
md = lambda s: nbf.v4.new_markdown_cell(s.strip("\n")); code = lambda s: nbf.v4.new_code_cell(s.strip("\n"))
SETUP = code("""
from pathlib import Path
import json, re, pandas as pd, duckdb
from IPython.display import Image, display, Markdown
RAIZ = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
EXP = RAIZ / "benchmarks/spark_export"; META = EXP / "meta"; FIG = RAIZ / "reports/figuras_p2"
pd.options.display.float_format = "{:,.2f}".format; pd.options.display.width = 200
""")
nbs = {}
nbs["01_ingestao"] = [md("""
# 01 · Ambiente e ingestão (Bronze)
**Ambiente:** Hadoop 3.4.1 (HDFS + YARN) e Spark 3.5.6 em contêineres Docker num servidor Windows 11 (Ryzen 7 8845HS, 31 GB), acessado por SSH sobre Tailscale.
YARN com 4,2 GB; HDFS com 1 DataNode (replicação 1). Código: `hdfs/docker-compose.yml`, `hdfs/docker/`. Comandos: `hdfs/cluster.sh ligar|desligar`.

**Ingestão:** `spark/coleta_hdfs.py` baixa os ZIPs oficiais da Receita (ou reaproveita ZIPs já presentes), grava os originais intactos em `/datalake/bronze/raw/competencia=2026-10/` e extrai os CSV em streaming; `spark/01_bronze.py` lê com **schema explícito** e grava Parquet particionado por `ano_inicio`, com `_arquivo_origem` e `_data_ingestao`.
"""), SETUP, code("""
meta = pd.read_csv(META / "coleta_hdfs.csv"); bz = json.load(open(META / "bronze_resumo.json"))
display(meta[["arquivo", "competencia", "data_download", "bytes_zip", "bytes_csv", "segundos"]].assign(zip_MB=lambda d: d.bytes_zip/1e6, csv_MB=lambda d: d.bytes_csv/1e6).drop(columns=["bytes_zip", "bytes_csv"]).head(8))
print(f"{len(meta)} arquivos | ZIPs: {meta.bytes_zip.sum()/1e9:.2f} GB | CSVs: {meta.bytes_csv.sum()/1e9:.1f} GB")
print("Linhas na Bronze (Spark):", f"{bz['estabelecimentos_linhas']:,} estabelecimentos |", f"{bz['empresas_linhas']:,} empresas")
p1 = pd.read_csv(RAIZ / "data/bronze/metadados_coleta.csv"); print("Linhas lidas na Parte 1:", f"{int(p1[p1.arquivo.str.startswith('Estab')].linhas_lidas.sum()):,}", "|", f"{int(p1[p1.arquivo.str.startswith('Empresas')].linhas_lidas.sum()):,}", "-> devem ser IGUAIS")
"""), md("""
### Verificação do HDFS (`hdfs fsck`) e schema explícito × inferência
O `fsck` reporta tamanho total, número de blocos e replicação por camada. Com 1 DataNode e fator de replicação 1, não há redundância de blocos (limitação registrada no relatório).
"""), code("""
print((RAIZ / "reports/fsck_hdfs.txt").read_text()[:1900])
display(pd.Series(bz["schema_vs_inferencia"]).to_frame("valor"))
print("A inferência leu cnpj_basico como inteiro (perde zeros à esquerda) e deixou as colunas sem nome; o tempo foi igual (~5,3 s).")
""")]
nbs["02_silver"] = [md("""
# 02 · Processamento Spark e camada Silver
`spark/02_silver.py` reescreve em **PySpark** todas as regras do log de limpeza da Parte 1: tipagem, decodificação (situação, motivo, CNAE, natureza, porte), duplicados (janela), flags de inválidos/outliers, integração com o IBGE via **broadcast join**, e grava Parquet particionado por `ano_inicio` e `uf`.
A Silver é processada **por faixa de anos** (com marcador de retomada) porque o shuffle do join com 70 M de Empresas encheu o disco numa versão de uma só passada.

**Chave de partição:** `ano_inicio` (consultas temporais filtram por ano → poda de partições: 10,6× mais rápido) e `uf` (comparações geográficas). Cardinalidade: 2.345 partições (muitos arquivos pequenos: limitação registrada).
"""), SETUP, code("""
log = pd.read_csv(META / "log_limpeza_spark.csv"); pd.set_option("display.max_colwidth", 85)
display(log[["problema", "decisao", "linhas_afetadas"]])
"""), md("### Validação contra a Parte 1 (os números devem bater)"), code("""
val = json.load(open(META / "silver_validacao.json")); display(pd.Series(val).to_frame("valor"))
assert val["linhas_2015_2025_spark"] == val["linhas_2015_2025_parte1"] == 39347584 and val["diferencas_ano_uf"] == 0
print("OK: Silver 2015-2025 = 39.347.584 linhas, idêntica à Parte 1 em todas as combinações ano x UF (0 diferenças).")
por_ano = pd.read_csv(META / "silver_linhas_por_ano.csv"); display(por_ano.tail(12))
nulos = pd.read_csv(META / "silver_nulos_por_coluna.csv", index_col=0); display(nulos[nulos.nulos > 0].sort_values("pct_nulos", ascending=False))
"""), md("""
**Achado de qualidade:** uma única chave repetida em `Empresas` (`08314885`) tinha uma linha sem porte e outra com porte `05`; a Parte 1 escolheu a com porte por acaso (`any_value`) e o Spark, a sem porte, dando 33 estabelecimentos de diferença. A regra do Spark agora **prefere o porte informado** (determinística).
""")]
nbs["03_gold"] = [md("""
# 03 · Data warehouse (Gold)
**Processo de negócio:** abertura e ciclo de vida de estabelecimentos. **Granularidade:** 1 estabelecimento (CNPJ de 14 dígitos).
**Esquema estrela:** fato `fact_estabelecimento` + 5 dimensões (`dim_tempo` com dois papéis, `dim_geografia`, `dim_cnae`, `dim_situacao`, `dim_perfil`) com chaves substitutas; fato auxiliar de população; 5 agregados. Diagrama e medidas: `docs/modelo_dimensional.md`.
Tabelas registradas no catálogo Spark (banco `gold`); o DW fica na Gold do HDFS (recalculável da Silver, sem duplicar dados, com poda por `ano_inicio`).
"""), SETUP, code("""
g = json.load(open(META / "gold_resumo.json")); t = g.pop("tempos_s")
display(pd.Series({k: v for k, v in g.items() if not k.startswith("fato_sem")}).to_frame("linhas"))
print("Integridade referencial (fato sem dimensão):", {k: v for k, v in g.items() if k.startswith("fato_sem")})
display(pd.Series(t).to_frame("segundos"))
"""), md("### As 10 consultas analíticas (Spark SQL sobre a Gold) e o plano de execução"), code("""
print((RAIZ / "warehouse/consultas.sql").read_text()[:1500], "...")
planos = json.load(open(EXP / "planos_explain_gold.json")); print("\\n--- plano de Q03 (explain formatted) ---\\n", planos["spark_sql_gold_Q03"][:1400])
"""), md("""
**Plano de execução / Spark UI.** O `explain` mostra `BroadcastHashJoin` para as dimensões pequenas, `HashAggregate` em dois estágios (parcial + final) e `Exchange` (shuffle) entre eles. Nos experimentos (`docs/analise_spark.md`) comparamos broadcast × sort-merge (0 × 14 MB de shuffle) e poda de partições (15 × 258 tarefas).
""")]
nbs["04_supabase_mongodb"] = [md("""
# 04 · Camada de serviço: Supabase (PostgreSQL) e MongoDB Atlas
**Recorte (igual nos dois):** amostra proporcional de **1,0%** dos estabelecimentos abertos em 2015–2025 (394.503), escolhida por hash determinístico do CNPJ (mantém a proporção por ano×UF); dimensões e agregados completos. Motivo: o plano Free do Supabase tem 500 MB e o M0 do Atlas, 512 MB (meta de 400 MB). Uma 1ª tentativa com 1,5% passou do limite do M0 e foi refeita.

**Supabase:** esquema `dw` (`supabase/schema.sql`): PKs nas dimensões, FKs e índices na fato, visões materializadas, papel `painel_leitura` (somente `SELECT`).
**Atlas:** coleção `estabelecimentos` **desnormalizada** (tempo, local, cnae, situacao e perfil embutidos), coleções `agg_*`, `populacao` e `dim_*` **referenciadas**. Descrições longas e repetidas (CNAE, motivo, nome da UF) não são embutidas: com tudo embutido o documento média 873 B e estourava o limite; com a poda, 634 B.
"""), SETUP, code("""
cs = pd.read_csv(RAIZ / "benchmarks/carga_supabase_tempos.csv"); ca = pd.read_csv(RAIZ / "benchmarks/carga_atlas_tempos.csv")
print("Carga Supabase:"); display(cs[["tabela", "linhas", "segundos", "linhas_por_s"]])
print("Carga Atlas:"); display(ca[["colecao", "documentos", "segundos", "docs_por_s"]])
print("Tamanho Supabase (MB):", round(pd.read_csv(RAIZ / "benchmarks/tamanho_supabase.csv").bytes.iloc[0]/1e6, 1), "de 500")
display(pd.read_csv(RAIZ / "benchmarks/tamanho_atlas.csv").head(5))
"""), md("### Validação: as 10 consultas retornam os mesmos números nas três plataformas"), code("""
import numpy as np
ref = EXP / "saidas_gold_recorte"; ok = []
for i in range(1, 11):
    q = f"Q{i:02d}"; s = pd.read_csv(ref / f"spark_sql_recorte_{q}.csv")
    for nome, arq in [("Supabase", RAIZ / f"benchmarks/saidas_supabase/supabase_{q}.csv"), ("Atlas", RAIZ / f"benchmarks/saidas_atlas/mongodb_{q}.csv")]:
        o = pd.read_csv(arq); igual = len(o) == len(s)
        for c in s.columns:
            if not igual: break
            igual = bool(np.allclose(o[c].fillna(0), s[c].fillna(0), rtol=1e-6)) if pd.api.types.is_numeric_dtype(s[c]) else bool((o[c].fillna("").astype(str).values == s[c].fillna("").astype(str).values).all())
        ok.append({"consulta": q, "plataforma": nome, "igual_ao_Spark_SQL": igual})
r = pd.DataFrame(ok).pivot(index="consulta", columns="plataforma", values="igual_ao_Spark_SQL"); display(r); assert r.values.all(); print("OK: 10/10 consultas idênticas nas duas plataformas.")
"""), md("O painel (`app/streamlit_app.py`) lê as duas fontes e traz um botão que compara os indicadores do filtro nas duas, mostrando que dão o mesmo número.")]
nbs["05_benchmarks"] = [md("""
# 05 · Testes de desempenho
**Protocolo:** cada configuração roda 5 vezes; reportamos **mediana e desvio-padrão das 4 últimas** (a 1ª é a execução "fria", analisada à parte); ações forçam a execução no Spark (`count`/`collect`); caches limpos entre execuções (`spark.catalog.clearCache()`); no Supabase/Atlas a latência de rede (`SELECT 1` / `ping`) é medida à parte e o tempo do servidor vem de `EXPLAIN ANALYZE` / `explain(executionStats)`. Tudo em `benchmarks/resultados.csv`, uma linha por execução.
**Limitações:** serviços gratuitos compartilhados e um único horário do dia; servidor com 1 nó; falhas seriam registradas como resultado (não houve falha de memória nesta base).
"""), SETUP, code("""
b = pd.read_csv(RAIZ / "benchmarks/resultados.csv"); print(len(b), "execuções registradas"); display(b.groupby(["Experimento", "Tecnologia"]).size().to_frame("execuções"))
for c in ["Tempo_s", "shuffle_mb", "tarefas"]: b[c] = pd.to_numeric(b[c], errors="coerce")
agg = lambda d: pd.Series({"fria_s": d.Tempo_s.iloc[0], "mediana_s": d.Tempo_s.iloc[1:].median(), "dp_s": d.Tempo_s.iloc[1:].std(), "tarefas": d.tarefas.median(), "shuffle_mb": d.shuffle_mb.median()})
exp = b[b.Experimento != "CONSULTAS"].groupby(["Experimento", "Tecnologia", "Formato", "Fração_dados", "Executores"], dropna=False).apply(agg).round(2); display(exp)
"""), code("""
for f in ["p1_tempo_por_consulta", "p2_tempo_servidor", "p3_speedup_executores", "p4_tamanho_por_formato", "p5_silver_x_gold", "p6_formato_poda_join"]: display(Image(FIG / f"{f}.png"))
"""), md("""
**Interpretação (detalhes em `docs/analise_spark.md` e `docs/comparacao_modelos.md`):** poda de partições (10,6×) e Parquet (2,9×) dão os maiores ganhos no Spark; o speedup com 3 executores é 2,2× (eficiência 74%, só 3 pontos, 1 nó); consultas sobre agregados dependem da latência de rede, e nas consultas sobre a fato o PostgreSQL é mais rápido no servidor que o MongoDB. A recomendação para esta base está no relatório.
""")]
nbs["06_visualizacoes"] = [md("""
# 06 · Visualizações analíticas (a partir da Gold)
Perguntas que só a base ampliada (73,8 M de linhas, todas as épocas) responde: séries mais longas (2000–2025), mais UFs e municípios, cruzamento com a população do IBGE. Há uma visualização **interativa** (`reports/figuras_p2/a_interativo_mapa_por_ano.html`).

**Achado que muda a leitura da Parte 1:** os picos de aberturas a cada 4 anos são **CNPJs de candidatos a cargos eletivos** (72% das aberturas de ago/2016, 62% de set/2020, 53% de ago/2024), todos com CNAE de organizações políticas. Sem eles, a série é suave e as composições setoriais não são distorcidas.
"""), SETUP, code("""
for f in ["a1_serie_longa", "a2_mapa_calor_uf_ano", "a3_mapa_uf_2025", "a4_composicao_setorial", "a5_sobrevivencia_coorte", "a6_municipios_top"]: display(Image(FIG / f"{f}.png"))
"""), code("""
con = duckdb.connect(); con.execute("PRAGMA memory_limit='3GB'"); con.execute("PRAGMA threads=2")
S = f"read_parquet('{RAIZ}/data/silver/estabelecimentos/**/*.parquet', hive_partitioning=true)"
display(con.execute(f\"\"\"SELECT ano_mes_inicio mes, count(*) aberturas, count(*) FILTER (WHERE natureza_juridica ILIKE '%Candidato%') candidatos,
  round(100.0*count(*) FILTER (WHERE natureza_juridica ILIKE '%Candidato%')/count(*),1) pct_candidatos FROM {S} WHERE ano_mes_inicio IN ('2016-08','2020-09','2024-08','2019-08','2023-08') GROUP BY 1 ORDER BY 1\"\"\").df())
"""), md("**Pergunta em aberto:** o pico de janeiro de 2025 (~585 mil aberturas) permanece mesmo sem os candidatos e não foi explicado.")]

for nome, cells in nbs.items():
    nb = nbf.v4.new_notebook(); nb.cells = cells; nb.metadata["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    if "--executar" in sys.argv:
        from nbclient import NotebookClient
        NotebookClient(nb, timeout=900, kernel_name="python3", resources={"metadata": {"path": str(NB)}}).execute()
    nbf.write(nb, NB / f"{nome}.ipynb"); print("ok", nome)
