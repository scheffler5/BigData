"""Gera notebooks/projeto_cnpj.ipynb (e opcionalmente o executa).

    python src/build_notebook.py            # só gera
    python src/build_notebook.py --executar # gera e executa (precisa de data/bronze e data/silver prontos)
"""
import sys
from pathlib import Path

import nbformat as nbf

RAIZ = Path(__file__).resolve().parents[1]
cells = []
md = lambda s: cells.append(nbf.v4.new_markdown_cell(s.strip("\n")))  # noqa: E731
code = lambda s: cells.append(nbf.v4.new_code_cell(s.strip("\n")))  # noqa: E731

# ====================================================================== 0. INTRODUÇÃO
md("""
# Empresas brasileiras (CNPJ): a dinâmica de abertura de estabelecimentos, 2015–2025
**Projeto final — Etapa 1:** coleta → análise exploratória → limpeza → visualizações.
Fonte: Receita Federal / [dados.gov.br](https://dados.gov.br) (CNPJ). Segunda fonte: IBGE (município, população, malha).

### Perguntas de pesquisa (ficha em `docs/proposta.md`)
1. Como evoluiu o número de aberturas entre 2015 e 2025 e há sazonalidade mensal?
2. Quais UFs/regiões têm a maior taxa de abertura **por 100 mil habitantes**?
3. Quais seções da CNAE concentram as aberturas e como mudou a composição?
4. Que proporção dos estabelecimentos de cada ano já foi baixada e em quanto tempo, por porte?
5. Como se distribuem porte, natureza jurídica e capital social das aberturas (matriz × filial)?

> **Reprodução:** `python src/ibge.py && python src/coleta.py && python src/limpeza.py` e depois execute este notebook (ver `README.md`).
""")
code("""
import sys, json, warnings
from pathlib import Path
warnings.filterwarnings("ignore")
RAIZ = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(RAIZ / "src"))
import config as cfg
import duckdb, numpy as np, pandas as pd
import matplotlib.pyplot as plt, matplotlib as mpl
from matplotlib.collections import PatchCollection
from matplotlib.patches import Polygon

pd.options.display.float_format = "{:,.2f}".format
pd.options.display.max_columns = 40
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlelocation": "left",
                     "axes.grid": True, "grid.alpha": .25, "font.size": 10})
FIG = RAIZ / "reports" / "figuras"; FIG.mkdir(parents=True, exist_ok=True)
AZUL, LARANJA, CINZA, VERDE = "#2a6fdb", "#e8710a", "#8a8f98", "#1e8e5a"

con = duckdb.connect()
con.execute("PRAGMA memory_limit='4GB'"); con.execute("PRAGMA threads=3"); con.execute("SET preserve_insertion_order=false")
con.execute(f"PRAGMA temp_directory='{cfg.BRONZE/'_tmp'}'")
BRZ = f"read_parquet('{cfg.BRONZE}/estabelecimentos/**/*.parquet', hive_partitioning=true)"
EMP = f"read_parquet('{cfg.BRONZE}/empresas/*.parquet')"
SIL = f"read_parquet('{cfg.SILVER}/estabelecimentos/**/*.parquet', hive_partitioning=true)"
q = lambda sql: con.execute(sql).df()
def salvar(nome): plt.tight_layout(); plt.savefig(FIG / f"{nome}.png", bbox_inches="tight"); plt.show()
fmt_mi = mpl.ticker.FuncFormatter(lambda v, _: f"{v/1e6:.1f} mi" if v >= 1e6 else f"{v/1e3:.0f} mil")
""")

# ====================================================================== 1. COLETA
md("""
## 1. Coleta
O script `src/coleta.py` lista a pasta da competência por WebDAV, baixa cada ZIP com **retomada e repetição** (backoff exponencial), **pula** arquivos já íntegros (tamanho + ZIP válido), recodifica de latin-1 para UTF-8 em streaming e grava Parquet **particionado por `ano_inicio` e `uf`** (zstd). Os metadados abaixo foram gravados pelo script.
""")
code("""
meta = pd.read_csv(cfg.BRONZE / "metadados_coleta.csv")
resumo = json.load(open(cfg.BRONZE / "metadados_resumo.json"))
display(meta[["arquivo","competencia","data_download","bytes_zip","bytes_csv","bytes_parquet","linhas_lidas","linhas_gravadas_recorte","colunas"]]
        .assign(bytes_zip=lambda d: (d.bytes_zip/1e6).round(1), bytes_csv=lambda d: (d.bytes_csv/1e6).round(1),
                bytes_parquet=lambda d: (d.bytes_parquet/1e6).round(1))
        .rename(columns={"bytes_zip":"zip_MB","bytes_csv":"csv_MB","bytes_parquet":"parquet_MB"}))
print(f"Arquivos: {resumo['arquivos']} | linhas lidas: {resumo['linhas_lidas']:,} | linhas no recorte 2015–2025: {resumo['linhas_gravadas']:,}")
print(f"ZIP: {resumo['gb_zip']} GB | CSV descompactado: {resumo['gb_csv']} GB | Parquet: {resumo['gb_parquet']} GB")
""")
md("### Benchmark CSV × Parquet (arquivo `Estabelecimentos1`, agregação por UF no mesmo recorte)")
code("""
bench = pd.read_csv(cfg.BRONZE / "benchmark_csv_parquet.csv"); display(bench)
est = meta[meta.arquivo.str.startswith("Estabelecimentos")]
print(f"Estabelecimentos: CSV {est.bytes_csv.sum()/1e9:.1f} GB (todas as épocas) -> Parquet {est.bytes_parquet.sum()/1e9:.2f} GB (recorte 2015–2025)")
""")
md("""
**Dificuldades impostas pela fonte** (registradas durante a coleta): (i) o repositório da Receita migrou para um Nextcloud em 2025 — a URL antiga retorna 404 e o acesso é por WebDAV com token público; (ii) CSV sem cabeçalho, `;`, aspas duplicadas dentro de campos (`"NIGTH CLUB ""TUTU"" LTDA"`) e codificação mista (o decodificador estrito de latin-1 falha), tratados com recodificação em streaming; (iii) `Estabelecimentos` e `Empresas` não são divididos de forma alinhada (o `cnpj_basico` de um arquivo `k` de Estabelecimentos não está no arquivo `k` de Empresas) → só é possível integrar com a coleta completa; (iv) código de município da RFB ≠ código IBGE; (v) o IBGE não publicou estimativa de população para 2023 (interpolação).
""")

# ====================================================================== 2. EDA
md("""
## 2. Análise exploratória (camada bronze — dados brutos)
A EDA vem **antes** da limpeza: o objetivo é conhecer a base e listar os problemas que a Seção 3 resolve.

### 2.1 Visão geral
""")
code("""
n_est = q(f"SELECT count(*) n FROM {BRZ}").n[0]
n_emp = q(f"SELECT count(*) n FROM {EMP}").n[0]
cols_b = q(f"DESCRIBE SELECT * FROM {BRZ}")
print(f"Estabelecimentos (recorte 2015–2025): {n_est:,} linhas x {len(cols_b)} colunas | Empresas: {n_emp:,} linhas x 7 colunas")
tipos_esp = {"cnpj_basico":"texto(8)","cnpj_ordem":"texto(4)","cnpj_dv":"texto(2)","identificador_matriz_filial":"categórica","nome_fantasia":"texto",
 "situacao_cadastral":"categórica","data_situacao_cadastral":"data","motivo_situacao_cadastral":"categórica","nome_cidade_exterior":"texto","pais":"categórica",
 "data_inicio_atividade":"data","cnae_fiscal_principal":"categórica","cnae_fiscal_secundaria":"texto(lista)","tipo_logradouro":"categórica","logradouro":"texto","numero":"texto",
 "complemento":"texto","bairro":"texto","cep":"texto(8)","uf":"categórica","municipio":"categórica (cód. RFB)","ddd1":"texto","telefone1":"texto","ddd2":"texto","telefone2":"texto",
 "ddd_fax":"texto","fax":"texto","correio_eletronico":"texto","situacao_especial":"texto","data_situacao_especial":"data","ano_inicio":"inteiro (partição)"}
amostra = q(f"SELECT * FROM {BRZ} USING SAMPLE 1000000 ROWS")
mem = amostra.memory_usage(deep=True).drop("Index")
visao = pd.DataFrame({"tipo_inferido_bronze": cols_b.set_index("column_name").column_type,
                      "tipo_esperado": pd.Series(tipos_esp),
                      "memoria_MB_por_1M_linhas": (mem/1e6).round(1)}).loc[cols_b.column_name]
display(visao)
print(f"Memória total (pandas, amostra de 1 M linhas): {mem.sum()/1e6:,.0f} MB -> extrapolado para {n_est:,} linhas: {mem.sum()/1e9*n_est/1e6:,.1f} GB (por isso a análise usa DuckDB/Parquet, não pandas).")
""")
md("""
Todas as colunas chegam como **texto** (a origem não tem tipos): datas em `AAAAMMDD`, códigos com zeros à esquerda e capital social com vírgula decimal. A conversão fica para a Seção 3.

### 2.2 Qualidade: ausentes, duplicados, domínio e codificação
""")
code("""
# ausentes (NULL ou string vazia) por coluna
exprs = ", ".join(f"100.0*count(*) FILTER (WHERE {c} IS NULL OR trim({c})='') / count(*) AS {c}"
                  for c in cols_b.column_name if c != "ano_inicio")
aus = q(f"SELECT {exprs} FROM {BRZ}").T.rename(columns={0: "pct_ausente"}).sort_values("pct_ausente", ascending=False)
display(aus.style.format("{:.1f}%").bar(color="#f4b183", vmin=0, vmax=100))
""")
code("""
# ausentes por ano (colunas com ausência relevante e não estrutural)
cols_ano = [c for c in ["nome_fantasia","cnae_fiscal_secundaria","correio_eletronico","complemento","telefone1","bairro","cep","numero"] if c in aus.index]
exprs = ", ".join(f"100.0*count(*) FILTER (WHERE {c} IS NULL OR trim({c})='') / count(*) AS {c}" for c in cols_ano)
aus_ano = q(f"SELECT ano_inicio AS ano, {exprs} FROM {BRZ} GROUP BY 1 ORDER BY 1").set_index("ano")
fig, ax = plt.subplots(figsize=(9, 4))
im = ax.imshow(aus_ano.T.values, aspect="auto", cmap="YlOrRd", vmin=0, vmax=100)
ax.set_xticks(range(len(aus_ano))); ax.set_xticklabels(aus_ano.index); ax.set_yticks(range(len(cols_ano))); ax.set_yticklabels(cols_ano)
for i in range(aus_ano.shape[1]):
    for j in range(aus_ano.shape[0]): ax.text(j, i, f"{aus_ano.iloc[j, i]:.0f}", ha="center", va="center", fontsize=7)
ax.grid(False); plt.colorbar(im, label="% ausente"); ax.set_title("A ausência de e-mail e telefone muda ao longo dos anos de abertura (% ausente)")
salvar("eda_ausentes_ano")
""")
code("""
# duplicados, valores fora do domínio, datas impossíveis, codificação
chk = q(f'''SELECT count(*) AS total,
  count(*) FILTER (WHERE situacao_cadastral NOT IN ('01','02','03','04','08')) AS situacao_fora_dominio,
  count(*) FILTER (WHERE identificador_matriz_filial NOT IN ('1','2')) AS matriz_filial_fora_dominio,
  count(*) FILTER (WHERE uf = 'EX') AS uf_exterior,
  count(*) FILTER (WHERE uf NOT IN ('AC','AL','AM','AP','BA','CE','DF','ES','GO','MA','MG','MS','MT','PA','PB','PE','PI','PR','RJ','RN','RO','RR','RS','SC','SE','SP','TO','EX')) AS uf_invalida,
  count(*) FILTER (WHERE TRY_STRPTIME(data_inicio_atividade,'%Y%m%d') IS NULL) AS data_inicio_invalida,
  count(*) FILTER (WHERE data_situacao_cadastral IN ('0','00000000','')) AS data_situacao_zerada,
  count(*) FILTER (WHERE data_situacao_cadastral < data_inicio_atividade AND data_situacao_cadastral NOT IN ('0','00000000','')) AS situacao_antes_do_inicio,
  count(*) FILTER (WHERE data_inicio_atividade > '{cfg.COMPETENCIA.replace("-","")}31') AS inicio_no_futuro,
  count(*) FILTER (WHERE length(cep) <> 8) AS cep_invalido,
  count(*) FILTER (WHERE regexp_matches(bairro, '[ÃÂ][^A-Za-z ]')) AS bairro_mojibake
FROM {BRZ}''').T.rename(columns={0: "linhas"})
chave = q(f"SELECT count(*) - count(DISTINCT cnpj_basico || cnpj_ordem || cnpj_dv) AS d FROM {BRZ}").d[0]
chk.loc["duplicados_chave_cnpj"] = chave
chk["% do total"] = (chk.linhas / n_est * 100).round(3)
display(chk)
""")
md("""
### 2.3 Univariada
**Categóricas:** frequência e cardinalidade.
""")
code("""
card = {c: q(f"SELECT count(DISTINCT {c}) n FROM {BRZ}").n[0] for c in
        ["uf","municipio","cnae_fiscal_principal","situacao_cadastral","motivo_situacao_cadastral","identificador_matriz_filial","pais"]}
display(pd.Series(card, name="cardinalidade").to_frame())
sit = q(f'''SELECT situacao_cadastral AS cod, count(*) n FROM {BRZ} GROUP BY 1 ORDER BY 2 DESC''')
sit["pct"] = (sit.n / sit.n.sum() * 100).round(2); display(sit)
ufs = q(f"SELECT uf, count(*) n FROM {BRZ} GROUP BY 1 ORDER BY 2 DESC")
fig, ax = plt.subplots(figsize=(9, 3.6)); ax.bar(ufs.uf, ufs.n, color=AZUL); ax.yaxis.set_major_formatter(fmt_mi)
ax.set_title("São Paulo concentra cerca de um terço das aberturas em valores absolutos"); salvar("eda_uf_contagem")
""")
md("**Numérica (capital social, tabela Empresas):** posição, dispersão e outliers por IQR e z-score.")
code("""
cap = q(f'''SELECT TRY_CAST(replace(capital_social, ',', '.') AS DOUBLE) AS capital FROM {EMP}
            USING SAMPLE 3000000 ROWS''')
cap = cap.capital.dropna()
desc = cap.describe(percentiles=[.01,.25,.5,.75,.95,.99,.999]).to_frame("capital_social_R$"); display(desc)
q1, q3 = cap.quantile([.25, .75]); iqr = q3 - q1
z = (cap - cap.mean()) / cap.std()
print(f"Zeros: {(cap==0).mean()*100:.1f}% | assimetria: {cap.skew():,.0f} | curtose: {cap.kurt():,.0f}")
print(f"Outliers IQR (> Q3+1,5·IQR = R$ {q3+1.5*iqr:,.0f}): {(cap > q3+1.5*iqr).mean()*100:.1f}%")
print(f"Outliers |z|>3: {(z.abs()>3).mean()*100:.3f}%  |  capital > R$ 1 bilhão: {(cap>1e9).sum()} na amostra  |  máximo: R$ {cap.max():,.0f}")
fig, ax = plt.subplots(1, 2, figsize=(10, 3.4))
ax[0].hist(np.log10(cap[cap > 0]), bins=60, color=AZUL); ax[0].set_xlabel("log10(capital social, R$)"); ax[0].set_title("Capital social é muito assimétrico: mediana de poucos milhares de reais")
ax[1].boxplot(np.log10(cap[cap > 0]), vert=False, showfliers=True, flierprops={"markersize": 1, "alpha": .2}); ax[1].set_xlabel("log10(capital social, R$)"); ax[1].set_yticks([])
salvar("eda_capital_distribuicao")
""")
md("""
**Outliers: erro ou fenômeno?** A cauda extrema tem as duas origens: (a) fenômeno real — grandes empresas e holdings com capital de bilhões; (b) erro de cadastro — valores como R$ 10¹⁵ para pequenas empresas, claramente digitação de zeros. Como não há como separar com certeza só pelo valor, a limpeza **marca** (`flag_capital_outlier` > R$ 1 bi) em vez de remover, e as análises de capital usam **mediana** e log.

### 2.4 Bivariada e temporal
""")
code("""
mensal = q(f'''SELECT substr(data_inicio_atividade,1,6) AS ym, count(*) n FROM {BRZ} GROUP BY 1 ORDER BY 1''')
mensal["data"] = pd.to_datetime(mensal.ym, format="%Y%m", errors="coerce"); mensal = mensal.dropna()
fig, ax = plt.subplots(figsize=(10, 3.6)); ax.plot(mensal.data, mensal.n, color=AZUL); ax.yaxis.set_major_formatter(fmt_mi)
ax.set_title("Evolução mensal das aberturas (bruto, antes da limpeza)"); salvar("eda_mensal_bruto")
""")
code("""
# cruzada: situação atual x ano de início (proporção por linha) e UF x situação
cruz = q(f'''SELECT ano_inicio AS ano, situacao_cadastral AS sit, count(*) n FROM {BRZ} GROUP BY 1,2''').pivot(index="ano", columns="sit", values="n").fillna(0)
cruz = cruz.div(cruz.sum(axis=1), axis=0) * 100
cruz.columns = [{"01":"Nula","02":"Ativa","03":"Suspensa","04":"Inapta","08":"Baixada"}.get(c, c) for c in cruz.columns]
display(cruz.round(1).style.background_gradient(cmap="Blues", axis=None).format("{:.1f}%"))
reg = q(f'''SELECT uf, count(*) n, 100.0*count(*) FILTER (WHERE situacao_cadastral='08')/count(*) AS pct_baixada FROM {BRZ} WHERE uf<>'EX' GROUP BY 1 ORDER BY 3 DESC''')
display(reg.head(5).rename(columns={"pct_baixada":"% baixadas"}).assign(**{"% baixadas": lambda d: d["% baixadas"].round(1)}))
""")
code("""
# correlação entre numéricas (amostra 1 M de estabelecimentos já ligados a Empresas pela chave)
corr_df = q(f'''SELECT TRY_CAST(replace(p.capital_social, ',', '.') AS DOUBLE) AS capital_social,
    CAST(e.ano_inicio AS INT) AS ano_inicio, CAST(substr(e.data_inicio_atividade,5,2) AS INT) AS mes_inicio,
    CAST(substr(e.cnae_fiscal_principal,1,2) AS INT) AS cnae_divisao, CAST(e.cnpj_ordem AS INT) AS ordem_estab,
    (e.situacao_cadastral='08')::INT AS baixada, (e.nome_fantasia<>'')::INT AS tem_nome_fantasia
  FROM {BRZ} e JOIN {EMP} p USING (cnpj_basico) WHERE hash(e.cnpj_basico) % 40 = 0''')
corr = corr_df.assign(capital_log=np.log10(corr_df.capital_social.clip(lower=1))).drop(columns="capital_social").corr(method="spearman")
fig, ax = plt.subplots(figsize=(6, 5)); im = ax.imshow(corr, cmap="RdBu_r", vmin=-1, vmax=1)
ax.set_xticks(range(len(corr))); ax.set_xticklabels(corr.columns, rotation=45, ha="right"); ax.set_yticks(range(len(corr))); ax.set_yticklabels(corr.columns)
for i in range(len(corr)):
    for j in range(len(corr)): ax.text(j, i, f"{corr.iloc[i,j]:.2f}", ha="center", va="center", fontsize=7)
ax.grid(False); plt.colorbar(im); ax.set_title("Correlação de Spearman (amostra) — relações em geral fracas"); salvar("eda_correlacao")
""")
md("### 2.5 Respostas preliminares às 5 perguntas")
code("""
cobertura = q(f"SELECT count(*) n_estab, count(*) FILTER (WHERE p.cnpj_basico IS NOT NULL) n_com_empresa FROM {BRZ} e LEFT JOIN {EMP} p USING (cnpj_basico)")
print("Integração com Empresas:", f"{cobertura.n_com_empresa[0]/cobertura.n_estab[0]*100:.2f}% dos estabelecimentos têm registro em Empresas")
a = q(f"SELECT ano_inicio AS ano, count(*) n FROM {BRZ} GROUP BY 1 ORDER BY 1").set_index("ano").n
print("\\nP1 — aberturas por ano:\\n", a.to_string())
print("\\nP1 — pico/vale mensal:", mensal.loc[mensal.n.idxmax(), "ym"], f"({mensal.n.max():,})", "/", mensal.loc[mensal.n.idxmin(), "ym"], f"({mensal.n.min():,})")
print("\\nP2 — top 5 UFs (contagem absoluta, sem taxa ainda):", ", ".join(ufs.uf.head(5)))
sec = q(f"SELECT substr(cnae_fiscal_principal,1,2) div, count(*) n FROM {BRZ} GROUP BY 1 ORDER BY 2 DESC LIMIT 5")
print("\\nP3 — divisões CNAE mais frequentes:", dict(zip(sec["div"], sec.n)))
print("\\nP4 — % baixadas por ano de início:\\n", cruz["Baixada"].round(1).to_string())
pf = q(f"SELECT porte, count(*) n FROM {EMP} GROUP BY 1 ORDER BY 2 DESC"); pf["pct"] = (pf.n/pf.n.sum()*100).round(1)
print("\\nP5 — porte das empresas (código):\\n", pf.to_string(index=False))
""")
md("### 2.6 Lista priorizada de problemas de qualidade")
code("""
prob = pd.DataFrame([
  ("1 (alta)", "Todas as colunas são texto; datas AAAAMMDD, capital com vírgula", "100% das linhas", "Converter tipos"),
  ("2 (alta)", "Código de município da RFB ≠ IBGE: impede ligar à população", f"{n_est:,} linhas", "Casar por (UF, nome normalizado) e medir não casados"),
  ("3 (alta)", "Duplicidade/consistência da chave CNPJ", f"{int(chave):,} duplicados", "Deduplicar por CNPJ de 14 dígitos"),
  ("4 (alta)", "Estabelecimentos sem registro em Empresas (porte/capital/natureza)", f"{(1-cobertura.n_com_empresa[0]/cobertura.n_estab[0])*100:.2f}% das linhas", "Manter com flag"),
  ("5 (média)", "Datas zeradas ('00000000') e situação anterior ao início", f"{int(chk.loc['data_situacao_zerada','linhas']):,} / {int(chk.loc['situacao_antes_do_inicio','linhas']):,}", "Nulo / flag"),
  ("6 (média)", "Capital social extremo (erro de digitação vs. fenômeno real)", f"{(cap>1e9).mean()*100:.4f}% (amostra)", "Flag; mediana nas análises"),
  ("7 (média)", "Estabelecimentos no exterior (UF = EX) sem município/população", f"{int(chk.loc['uf_exterior','linhas']):,}", "Flag; fora de taxas/mapa"),
  ("8 (baixa)", "Mistura de codificação (mojibake) em campos de texto livre", f"{int(chk.loc['bairro_mojibake','linhas']):,} em bairro", "Descartar campos sem uso"),
  ("9 (baixa)", "Campos pessoais/alta ausência (telefone, e-mail, fax, complemento)", "ver 2.2", "Descartar; manter indicadores"),
], columns=["prioridade", "problema", "magnitude", "ação prevista (Seção 3)"])
display(prob)
""")

# ====================================================================== 3. LIMPEZA
md("""
## 3. Limpeza e tratamento (bronze → silver)
`src/limpeza.py` aplica cada decisão e **mede o efeito** (linhas afetadas / antes / depois). Ele (i) padroniza nomes e tipos, (ii) decodifica códigos (situação, motivo, CNAE, natureza, porte), (iii) integra o **IBGE** (município, região, população) e a tabela **Empresas**, (iv) trata duplicados/inválidos/outliers com regra explícita, (v) cria variáveis derivadas e (vi) grava a silver em Parquet particionado por `ano_inicio`/`uf`.
""")
code("""
import importlib, limpeza
if not (cfg.SILVER / "log_limpeza.csv").exists():      # só executa se ainda não foi gerada
    importlib.reload(limpeza).main()
log = pd.read_csv(cfg.SILVER / "log_limpeza.csv")
pd.set_option("display.max_colwidth", 90)
display(log)
""")
code("""
n_silver = q(f"SELECT count(*) n FROM {SIL}").n[0]
print(f"Bronze: {n_est:,} linhas -> Silver: {n_silver:,} linhas ({(n_est-n_silver):,} removidas, {(n_est-n_silver)/n_est*100:.3f}%)")
integr = q(f'''SELECT 100.0*count(*) FILTER (WHERE cod_municipio_ibge IS NOT NULL AND NOT flag_exterior)/count(*) FILTER (WHERE NOT flag_exterior) AS pct_mun_ibge,
               100.0*count(*) FILTER (WHERE NOT flag_sem_empresa)/count(*) AS pct_com_empresa FROM {SIL}''')
print(f"Integração IBGE: {integr.pct_mun_ibge[0]:.2f}% dos estabelecimentos (fora exterior) ligados a um município IBGE | Integração Empresas: {integr.pct_com_empresa[0]:.2f}%")
display(q(f"SELECT * FROM {SIL} LIMIT 3").T)
""")

# ====================================================================== 4. VISUALIZAÇÕES
md("""
## 4. Visualizações
Cada título é a **conclusão** que o gráfico sustenta (valores calculados na execução).
""")
code("""
g_mes = pd.read_parquet(cfg.GOLD / "aberturas_mensal.parquet").sort_values("ano_mes_inicio")
g_uf = pd.read_parquet(cfg.GOLD / "aberturas_uf_ano.parquet")
g_mun = pd.read_parquet(cfg.GOLD / "aberturas_municipio_ano.parquet")
g_mes["data"] = pd.to_datetime(g_mes.ano_mes_inicio + "-01")
""")
md("### V1 — Série temporal: tendência e sazonalidade (revisada na Parte 2: sem candidatos a cargo eletivo)")
code("""
# Revisão (Parte 2): os picos mensais a cada 4 anos são CNPJs de candidatos (natureza "Candidato a Cargo Político Eletivo",
# CNAE de organizações políticas). A série "sem candidatos" mostra a tendência real de abertura de negócios.
cand = q(f"SELECT ano_mes_inicio AS ym, count(*) AS n, count(*) FILTER (WHERE natureza_juridica ILIKE '%Candidato%') AS c FROM {SIL} GROUP BY 1 ORDER BY 1")
cand["data"] = pd.to_datetime(cand.ym + "-01"); cand["sem_c"] = cand.n - cand.c; cand["mm12"] = cand.sem_c.rolling(12, center=True).mean()
pico = cand.loc[cand.n.idxmax()]; pico_sem = cand.loc[cand.sem_c.idxmax()]
fig, ax = plt.subplots(figsize=(10, 3.8))
ax.plot(cand.data, cand.n, color=CINZA, lw=1, label="todas as aberturas"); ax.plot(cand.data, cand.sem_c, color=VERDE, lw=1.2, label="sem candidatos a cargo eletivo")
ax.plot(cand.data, cand.mm12, color=AZUL, lw=2.4, label="média móvel 12 meses (sem candidatos)"); ax.yaxis.set_major_formatter(fmt_mi); ax.legend(frameon=False)
ax.set_title(f"O pico bruto de {pico.ym} ({pico.n/1e3:,.0f} mil) é efeito eleitoral: {pico.c/pico.n*100:.0f}% eram candidatos; sem eles o máximo foi {pico_sem.ym} ({pico_sem.sem_c/1e3:,.0f} mil)")
salvar("v01_serie_mensal")
""")
md("### V2 — Sazonalidade: mapa de calor mês × ano")
code("""
piv = g_mes.pivot(index="ano", columns="mes", values="aberturas")
rel = piv.div(piv.mean(axis=1), axis=0)          # índice sazonal: 1 = média do ano
mes_forte = rel.mean().idxmax(); mes_fraco = rel.mean().idxmin()
nomes = ["jan","fev","mar","abr","mai","jun","jul","ago","set","out","nov","dez"]
fig, ax = plt.subplots(figsize=(9, 4.2)); im = ax.imshow(rel.values, aspect="auto", cmap="RdYlBu_r", vmin=.5, vmax=1.5)
ax.set_xticks(range(12)); ax.set_xticklabels(nomes); ax.set_yticks(range(len(rel))); ax.set_yticklabels(rel.index); ax.grid(False)
for i in range(rel.shape[0]):
    for j in range(rel.shape[1]): ax.text(j, i, f"{rel.iloc[i,j]:.2f}", ha="center", va="center", fontsize=7)
plt.colorbar(im, label="índice (1 = média do ano)")
ax.set_title(f"{nomes[mes_forte-1].capitalize()} é, em média, o mês de mais aberturas e {nomes[mes_fraco-1]} o mais fraco")
salvar("v02_sazonalidade")
""")
md("### V3 — Comparação entre categorias: taxa por 100 mil habitantes por UF")
code("""
ano_ref = g_uf.ano.max() if g_uf.ano.max() <= 2025 else 2025
t = g_uf[g_uf.ano == ano_ref].sort_values("aberturas_por_100mil")
cor = [LARANJA if u in t.tail(3).uf.values else AZUL for u in t.uf]
fig, ax = plt.subplots(figsize=(8, 6.5)); ax.barh(t.uf, t.aberturas_por_100mil, color=cor)
for y, v in enumerate(t.aberturas_por_100mil): ax.text(v, y, f" {v:,.0f}", va="center", fontsize=8)
ax.set_xlabel("aberturas por 100 mil habitantes")
ax.set_title(f"Em {ano_ref}, {t.uf.iloc[-1]} teve a maior taxa de aberturas ({t.aberturas_por_100mil.iloc[-1]:,.0f}/100 mil), {t.aberturas_por_100mil.iloc[-1]/t.aberturas_por_100mil.iloc[0]:.1f}× a de {t.uf.iloc[0]}")
salvar("v03_uf_taxa")
""")
md("### V4 — Mapa coroplético por UF (taxa por 100 mil habitantes)")
code("""
geo = json.load(open(cfg.BRONZE / "ibge" / "malha_uf.geojson"))
uf_cod = pd.read_parquet(cfg.BRONZE / "ibge" / "municipios.parquet")[["cod_uf", "uf"]].drop_duplicates()
cod2uf = dict(zip(uf_cod.cod_uf.astype(str), uf_cod.uf))
def mapa(valores, titulo, nome, cmap="YlOrRd", rotulo=""):
    fig, ax = plt.subplots(figsize=(7, 7)); patches, vals = [], []
    for f in geo["features"]:
        uf = cod2uf.get(str(f["properties"]["codarea"])); g = f["geometry"]
        polys = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        for p in polys:
            patches.append(Polygon(np.array(p[0]), closed=True)); vals.append(valores.get(uf, np.nan))
    pc = PatchCollection(patches, cmap=cmap, edgecolor="white", linewidth=.6); pc.set_array(np.array(vals)); ax.add_collection(pc)
    ax.autoscale_view(); ax.set_aspect("equal"); ax.axis("off"); plt.colorbar(pc, shrink=.6, label=rotulo); ax.set_title(titulo)
    salvar(nome)
tm = g_uf[g_uf.ano == ano_ref].set_index("uf").aberturas_por_100mil
mapa(tm.to_dict(), f"As maiores taxas de abertura em {ano_ref} estão no {'Centro-Sul' if tm.nlargest(5).index.isin(['SC','PR','DF','GO','MT','MS','SP','RS','MG','ES']).sum()>=3 else 'país fora do Centro-Sul'} (aberturas por 100 mil hab.)", "v04_mapa_uf", rotulo="aberturas / 100 mil hab.")
""")
md("### V5 — Composição setorial (seções CNAE) e mudança 2015 × 2025")
code("""
sec = q(f'''SELECT ano_inicio AS ano, cnae_secao_nome AS secao, count(*) n FROM {SIL} WHERE cnae_secao_nome IS NOT NULL GROUP BY 1,2''')
tot = sec.groupby("ano").n.transform("sum"); sec["pct"] = sec.n / tot * 100
a, b = sec[sec.ano == 2015].set_index("secao").pct, sec[sec.ano == 2025].set_index("secao").pct
cmp_ = pd.DataFrame({"2015": a, "2025": b}).fillna(0); cmp_["delta"] = cmp_["2025"] - cmp_["2015"]
top = cmp_.sort_values("2025").tail(10)
fig, ax = plt.subplots(figsize=(9, 5)); y = np.arange(len(top)); ax.barh(y - .2, top["2015"], .4, color=CINZA, label="2015"); ax.barh(y + .2, top["2025"], .4, color=AZUL, label="2025")
ax.set_yticks(y); ax.set_yticklabels(top.index); ax.set_xlabel("% das aberturas do ano"); ax.legend(frameon=False)
gan, per = cmp_.delta.idxmax(), cmp_.delta.idxmin()
ax.set_title(f"'{gan}' ganhou {cmp_.delta.max():.1f} p.p. de participação entre 2015 e 2025; '{per}' perdeu {abs(cmp_.delta.min()):.1f} p.p.")
salvar("v05_setores")
""")
md("### V6 — Distribuição: dias até a baixa por porte (violino/boxplot)")
code("""
dur = q(f'''SELECT porte_empresa AS porte, dias_ate_baixa AS dias FROM {SIL}
            WHERE flag_baixada_com_data AND dias_ate_baixa IS NOT NULL AND porte_empresa IS NOT NULL AND hash(cnpj) % 25 = 0''')
ordem = ["Microempresa", "Pequeno porte", "Demais"]; ordem = [o for o in dur.porte.unique() if o in ordem or True]
grp = [np.log10(dur[dur.porte == p].dias.clip(lower=1)) for p in ordem]
fig, ax = plt.subplots(figsize=(9, 4.2)); parts = ax.violinplot(grp, showmedians=True)
for pc in parts["bodies"]: pc.set_facecolor(AZUL); pc.set_alpha(.5)
ax.set_xticks(range(1, len(ordem) + 1)); ax.set_xticklabels(ordem); ax.set_ylabel("log10(dias até a baixa)")
med = dur.groupby("porte").dias.median()
ax.set_title("Dias até a baixa: " + "; ".join(f"mediana {p.lower()} = {med[p]:,.0f} d" for p in ordem if p in med))
salvar("v06_duracao_porte")
""")
md("### V7 — Relação entre duas variáveis: população do município × aberturas")
code("""
m = g_mun[g_mun.ano == ano_ref]
rho = np.corrcoef(np.log10(m.populacao), np.log10(m.aberturas))[0, 1]
fig, ax = plt.subplots(figsize=(7.5, 5)); ax.scatter(m.populacao, m.aberturas, s=6, alpha=.35, color=AZUL)
ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlabel("população do município"); ax.set_ylabel(f"aberturas em {ano_ref}")
ax.set_title(f"Municípios maiores abrem mais empresas, quase proporcionalmente à população (r = {rho:.2f} em log-log)")
salvar("v07_populacao_aberturas")
""")
md("### V8 — Sobrevivência: % de baixadas por coorte de ano de abertura")
code("""
surv = q(f'''SELECT ano_inicio AS ano, 100.0*count(*) FILTER (WHERE cod_situacao_cadastral='08')/count(*) AS pct_baixada,
                    100.0*count(*) FILTER (WHERE cod_situacao_cadastral='02')/count(*) AS pct_ativa,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY dias_ate_baixa) AS mediana_dias_baixa
             FROM {SIL} GROUP BY 1 ORDER BY 1''')
fig, ax = plt.subplots(figsize=(9, 3.8)); ax.bar(surv.ano.astype(str), surv.pct_baixada, color=LARANJA)
for i, v in enumerate(surv.pct_baixada): ax.text(i, v + .5, f"{v:.0f}%", ha="center", fontsize=8)
ax.set_ylabel("% já baixadas")
ax.set_title(f"{surv.pct_baixada.iloc[0]:.0f}% dos estabelecimentos abertos em {int(surv.ano.iloc[0])} já foram baixados, contra {surv.pct_baixada.iloc[-1]:.0f}% dos de {int(surv.ano.iloc[-1])}")
salvar("v08_sobrevivencia")
""")
md("### V9 — Perfil: porte × tipo de estabelecimento, e correlação de variáveis numéricas")
code("""
perfil = q(f'''SELECT tipo_estabelecimento AS tipo, porte_empresa AS porte, count(*) n FROM {SIL} WHERE porte_empresa IS NOT NULL GROUP BY 1,2''').pivot(index="tipo", columns="porte", values="n").fillna(0)
perfil = perfil.div(perfil.sum(axis=1), axis=0) * 100
ax = perfil.plot(kind="barh", stacked=True, figsize=(9, 2.8), colormap="Blues", edgecolor="white"); ax.set_xlabel("% dos estabelecimentos"); ax.legend(frameon=False, ncol=4, loc="upper center", bbox_to_anchor=(.5, -.25))
ax.set_title(f"Microempresas respondem por {perfil['Microempresa'].mean():.0f}% das aberturas (matriz e filial)")
salvar("v09_porte_tipo")
num = q(f'''SELECT ln(greatest(capital_social,1)) AS ln_capital, dias_ate_baixa, cnae_divisao, mes_inicio, ano_inicio,
                   (tem_nome_fantasia)::INT AS nome_fantasia, (tem_email)::INT AS email FROM {SIL}
            WHERE hash(cnpj) % 30 = 0 AND NOT flag_capital_outlier''')
c = num.corr(method="spearman")
fig, ax = plt.subplots(figsize=(6, 5)); im = ax.imshow(c, cmap="RdBu_r", vmin=-1, vmax=1)
ax.set_xticks(range(len(c))); ax.set_xticklabels(c.columns, rotation=45, ha="right"); ax.set_yticks(range(len(c))); ax.set_yticklabels(c.columns); ax.grid(False)
for i in range(len(c)):
    for j in range(len(c)): ax.text(j, i, f"{c.iloc[i,j]:.2f}", ha="center", va="center", fontsize=7)
plt.colorbar(im); ax.set_title("Correlação (Spearman) entre variáveis numéricas da base tratada"); salvar("v10_correlacao_silver")
""")
md("### V11 — Antes × depois da limpeza")
code("""
lg = log[(log.linhas_afetadas > 0) & (~log.problema.str.startswith("Total"))].copy()
lg["rot"] = lg.problema.str.slice(0, 62) + "…"
lg = lg.sort_values("linhas_afetadas")
fig, ax = plt.subplots(1, 2, figsize=(13, 4.6), gridspec_kw={"width_ratios": [1.5, 1], "wspace": .6})
ax[0].barh(lg.rot, lg.linhas_afetadas, color=LARANJA); ax[0].set_xscale("log"); ax[0].set_xlabel("linhas afetadas (escala log)")
ax[0].set_title("Decisões de limpeza afetam de centenas a milhões de linhas", fontsize=10)
cap_b = q(f"SELECT TRY_CAST(replace(capital_social, ',', '.') AS DOUBLE) AS c FROM {EMP} USING SAMPLE 1000000 ROWS").c.dropna()
cap_s = q(f"SELECT capital_social AS c FROM {SIL} WHERE NOT flag_capital_outlier AND capital_social IS NOT NULL USING SAMPLE 1000000 ROWS").c
bins = np.linspace(0, 8, 50)
ax[1].hist(np.log10(cap_b[cap_b > 0].clip(upper=1e15)), bins=np.linspace(0, 15, 60), alpha=.5, color=CINZA, label="antes (bruto)")
ax[1].hist(np.log10(cap_s[cap_s > 0]), bins=np.linspace(0, 15, 60), alpha=.6, color=AZUL, label="depois (sem outliers)")
ax[1].set_yscale("log"); ax[1].set_xlabel("log10(capital social)"); ax[1].legend(frameon=False)
ax[1].set_title(f"Capital máx.: {cap_b.max():.0e} → {cap_s.max():.0e}", fontsize=10)
salvar("v11_antes_depois")
print(f"Linhas bronze → silver: {n_est:,} → {n_silver:,}")
""")
md("""
## 5. Respostas às perguntas de pesquisa
As respostas numéricas completas estão no relatório (`reports/relatorio.md`), gerado a partir destas mesmas tabelas por `src/gerar_relatorio.py`.

## 6. Limitações e próximos passos
Ver Seção 5 do relatório. Principais: viés de estoque (a base é uma fotografia de 2026-10), casamento de município por nome (não por código), população 2023 interpolada, e o campo CNAE secundário não explorado. A Parte 2 parte de `data/silver` e `data/gold`.
""")

nb = nbf.v4.new_notebook()
nb.cells = cells
nb.metadata["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
saida = RAIZ / "notebooks" / "projeto_cnpj.ipynb"
saida.parent.mkdir(exist_ok=True)

if "--executar" in sys.argv:
    from nbclient import NotebookClient
    NotebookClient(nb, timeout=3600, kernel_name="python3", resources={"metadata": {"path": str(saida.parent)}}).execute()
nbf.write(nb, saida)
print("Notebook gravado em", saida)
