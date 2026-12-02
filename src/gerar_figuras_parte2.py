"""Gera as figuras da Parte 2 em reports/figuras_p2/ a partir da Gold exportada e dos benchmarks medidos.
Analíticas (6, incl. 1 interativa): séries longas, mapa, mapa de calor UF x ano, composição setorial, sobrevivência por coorte, municípios.
Desempenho (6): tempo por tecnologia, tempo no servidor × rede, speedup, tamanho por formato, Silver × Gold, formato/poda/broadcast.
Cada título expressa a conclusão (valores calculados aqui)."""
import json, re
from pathlib import Path
import duckdb, numpy as np, pandas as pd
import matplotlib as mpl, matplotlib.pyplot as plt
from matplotlib.collections import PatchCollection
from matplotlib.patches import Polygon
import plotly.express as px

RAIZ = Path(__file__).resolve().parents[1]; OUT = RAIZ / "reports/figuras_p2"; OUT.mkdir(parents=True, exist_ok=True)
G = lambda t: f"read_parquet('{RAIZ}/data/gold_export/{t}/*.parquet')"
con = duckdb.connect(); q = lambda s: con.execute(s).df()
AZUL, LARANJA, VERDE, CINZA = "#2a6fdb", "#e8710a", "#1e8e5a", "#8a8f98"
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 11, "axes.titleweight": "bold",
                     "axes.titlelocation": "left", "axes.grid": True, "grid.alpha": .25, "font.size": 9.5})
FONTE = "Fonte: Receita Federal (CNPJ 2026-10) e IBGE; tratamento próprio."
def salvar(nome, fonte=FONTE):
    plt.gcf().text(0.01, -0.02, fonte, fontsize=7.5, color="#666"); plt.tight_layout(); plt.savefig(OUT / f"{nome}.png", bbox_inches="tight"); plt.close()

# ---------------------------------------------------------------- analíticas
m = q(f"SELECT ano_mes, SUM(aberturas) n FROM {G('agg_aberturas_uf_mes')} WHERE ano BETWEEN 2000 AND 2025 GROUP BY 1 ORDER BY 1")
m["data"] = pd.to_datetime(m.ano_mes + "-01"); m["mm12"] = m.n.rolling(12, center=True).mean()
# candidatos a cargo eletivo (natureza jurídica "Candidato a Cargo Político Eletivo"): verificado na Silver da Parte 1 (2015-2025)
cd = duckdb.connect(); cd.execute("PRAGMA memory_limit='3GB'"); cd.execute("PRAGMA threads=2")
cand = cd.execute(f"""SELECT ano_mes_inicio ano_mes, count(*) n, count(*) FILTER (WHERE natureza_juridica ILIKE '%Candidato%') cand
    FROM read_parquet('{RAIZ}/data/silver/estabelecimentos/**/*.parquet', hive_partitioning=true) GROUP BY 1 ORDER BY 1""").df()
cand["data"] = pd.to_datetime(cand.ano_mes + "-01"); cand["sem_cand"] = cand.n - cand.cand
a00 = m[m.data.dt.year == 2005].n.sum(); a25 = m[m.data.dt.year == 2025].n.sum()
fig, ax = plt.subplots(1, 2, figsize=(11, 3.8), gridspec_kw={"width_ratios": [1.25, 1]})
ax[0].plot(m.data, m.n, color=CINZA, lw=.8, label="mensal"); ax[0].plot(m.data, m.mm12, color=AZUL, lw=2, label="média móvel 12 meses")
for ano in (2004, 2008, 2012, 2016, 2020, 2024): ax[0].axvline(pd.Timestamp(f"{ano}-08-15"), color=LARANJA, lw=.8, ls=":")
ax[0].yaxis.set_major_formatter(mpl.ticker.FuncFormatter(lambda v, _: f"{v/1e3:.0f} mil")); ax[0].set_ylabel("estabelecimentos abertos por mês"); ax[0].legend(frameon=False, loc="upper left")
ax[0].set_title(f"Aberturas por mês, 2000–2025: de {a00/1e6:.1f} mi ao ano (2005) a {a25/1e6:.1f} mi (2025)".replace(".", ","), fontsize=9)
ax[1].plot(cand.data, cand.n, color=CINZA, lw=1, label="todas as aberturas"); ax[1].plot(cand.data, cand.sem_cand, color=VERDE, lw=1.8, label="sem candidatos a cargo eletivo")
ax[1].yaxis.set_major_formatter(mpl.ticker.FuncFormatter(lambda v, _: f"{v/1e3:.0f} mil")); ax[1].legend(frameon=False, loc="upper left")
pico = cand.loc[cand.n.idxmax()]; ax[1].set_title(f"{pico.cand/pico.n*100:.0f}% das aberturas de {pico.ano_mes} eram candidatos; sem eles, série suave", fontsize=9)
salvar("a1_serie_longa", "Fonte: Receita Federal (CNPJ 2026-10). Picos de 2016, 2020 e 2024 verificados (53–72% candidatos); 2004/2008/2012 seguem o mesmo ciclo (não verificado). O pico de jan/2025 não é de candidatos e segue sem explicação.")

t = q(f"SELECT uf, ano, aberturas_por_100mil taxa, regiao FROM {G('agg_aberturas_uf_ano_taxa')} WHERE ano BETWEEN 2015 AND 2025")
h = t.pivot(index="uf", columns="ano", values="taxa"); h = h.loc[h[2025].sort_values(ascending=False).index]
fig, ax = plt.subplots(figsize=(8, 7)); im = ax.imshow(h.values, aspect="auto", cmap="YlOrRd"); ax.set_xticks(range(h.shape[1])); ax.set_xticklabels(h.columns, rotation=45)
ax.set_yticks(range(len(h))); ax.set_yticklabels(h.index); ax.grid(False); plt.colorbar(im, label="aberturas por 100 mil hab.")
ax.set_title(f"{h.index[0]} lidera a taxa de abertura em 2025 ({h[2025].iloc[0]:,.0f}/100 mil); {h.index[-1]} tem a menor ({h[2025].iloc[-1]:,.0f})".replace(",", ".")); salvar("a2_mapa_calor_uf_ano")

geo = json.load(open(RAIZ / "data/bronze/ibge/malha_uf.geojson")); cod = pd.read_parquet(RAIZ / "data/bronze/ibge/municipios.parquet")[["cod_uf", "uf"]].drop_duplicates()
c2u = dict(zip(cod.cod_uf.astype(str), cod.uf)); v = t[t.ano == 2025].set_index("uf").taxa
fig, ax = plt.subplots(figsize=(6.8, 6.8)); patches, vals = [], []
for f in geo["features"]:
    uf = c2u.get(str(f["properties"]["codarea"])); g = f["geometry"]; polys = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
    for p in polys: patches.append(Polygon(np.array(p[0]), closed=True)); vals.append(v.get(uf, np.nan))
pc = PatchCollection(patches, cmap="YlOrRd", edgecolor="white", linewidth=.6); pc.set_array(np.array(vals)); ax.add_collection(pc); ax.autoscale_view(); ax.set_aspect("equal"); ax.axis("off")
plt.colorbar(pc, shrink=.6, label="aberturas por 100 mil hab."); t3 = v.sort_values(ascending=False).head(3); ax.set_title("Em 2025, as maiores taxas de abertura são de " + ", ".join(f"{u} ({x:,.0f})".replace(",", ".") for u, x in t3.items()) + " por 100 mil hab.", fontsize=9.5); salvar("a3_mapa_uf_2025")

# composição setorial SEM candidatos a cargo eletivo (todos têm CNAE de organizações políticas, seção S: distorcem anos eleitorais)
s = cd.execute(f"""SELECT ano_inicio ano, cnae_secao_nome sec, count(*) n FROM read_parquet('{RAIZ}/data/silver/estabelecimentos/**/*.parquet', hive_partitioning=true)
    WHERE cnae_secao_nome IS NOT NULL AND natureza_juridica NOT ILIKE '%Candidato%' GROUP BY 1,2""").df()
p = s.pivot(index="ano", columns="sec", values="n").fillna(0); p = p.div(p.sum(axis=1), axis=0) * 100; top = p.mean().sort_values(ascending=False).head(6).index
p2 = p[top].copy(); p2["Demais seções"] = 100 - p2.sum(axis=1)
fig, ax = plt.subplots(figsize=(9, 4)); ax.stackplot(p2.index.astype(int), p2.T.values, labels=p2.columns, colors=["#2a6fdb", "#e8710a", "#1e8e5a", "#9b59b6", "#f1c40f", "#16a085", "#cfd3d8"]); ax.set_xlim(2015, 2025)
ax.set_xticks(range(2015, 2026)); ax.set_ylabel("% das aberturas do ano (sem candidatos)"); ax.legend(loc="center left", bbox_to_anchor=(1, .5), frameon=False, fontsize=8)
d = (p.loc[2025] - p.loc[2015]); vc = lambda x: f"{x:.1f}".replace(".", ",")
ax.set_title(f"Transporte e armazenagem ganhou {vc(d[d.index.str.startswith('Transporte')].iloc[0])} p.p. desde 2015; comércio perdeu {vc(abs(d[d.index.str.startswith('Comércio')].iloc[0]))} p.p.", fontsize=9.5)
salvar("a4_composicao_setorial", "Fonte: Receita Federal (CNPJ 2026-10). Exclui CNPJs de candidatos a cargo eletivo (CNAE de organizações políticas), que distorcem anos eleitorais.")

c = q(f"SELECT ano, SUM(estabelecimentos) n, SUM(baixados) b FROM {G('agg_sobrevivencia_coorte')} WHERE ano BETWEEN 2000 AND 2025 GROUP BY 1 ORDER BY 1"); c["pct"] = c.b / c.n * 100
fig, ax = plt.subplots(figsize=(9, 3.6)); ax.bar(c.ano, c.pct, color=LARANJA); ax.set_ylabel("% já baixados"); ax.set_xlabel("ano de abertura (coorte)")
ax.set_title(f"Quanto mais antiga a coorte, maior a fração baixada: {c.pct.iloc[0]:.0f}% das de {int(c.ano.iloc[0])} contra {c.pct.iloc[-1]:.0f}% das de {int(c.ano.iloc[-1])}"); salvar("a5_sobrevivencia_coorte")

mu = q(f"SELECT municipio, uf, populacao, aberturas, aberturas_por_100mil taxa FROM {G('agg_aberturas_municipio_ano')} WHERE ano = 2025 AND populacao >= 100000 ORDER BY taxa DESC LIMIT 15").sort_values("taxa")
fig, ax = plt.subplots(figsize=(8, 5)); ax.barh(mu.municipio + " (" + mu.uf + ")", mu.taxa, color=AZUL); ax.set_xlabel("aberturas por 100 mil habitantes, 2025")
ax.set_title(f"Entre os municípios com 100 mil+ habitantes, {mu.municipio.iloc[-1]} ({mu.uf.iloc[-1]}) tem a maior taxa ({mu.taxa.iloc[-1]:,.0f}/100 mil)".replace(",", ".")); salvar("a6_municipios_top")


def _area(anel): return sum((x2 - x1) * (y2 + y1) for (x1, y1), (x2, y2) in zip(anel, anel[1:] + anel[:1])) / 2   # > 0: sentido horário

def corrigir_sentido(geo):
    """Plotly/D3 exigem anel externo no sentido horário e buracos no anti-horário; o GeoJSON do IBGE vem ao contrário (mapa sai todo pintado)."""
    def ajusta(pol):
        return [a if (_area([tuple(c[:2]) for c in a]) > 0) == (i == 0) else a[::-1] for i, a in enumerate(pol)]
    for f in geo["features"]:
        g = f["geometry"]; g["coordinates"] = [ajusta(p) for p in g["coordinates"]] if g["type"] == "MultiPolygon" else ajusta(g["coordinates"])
    return geo

# interativa: mapa por ano (controle deslizante)
ti = t.merge(cod, on="uf"); ti["cod_uf"] = ti.cod_uf.astype(str)
fi = px.choropleth(ti.sort_values("ano"), geojson=corrigir_sentido(json.loads(json.dumps(geo))), locations="cod_uf", featureidkey="properties.codarea", color="taxa", animation_frame="ano", hover_name="uf",
                   color_continuous_scale="YlOrRd", range_color=(0, ti.taxa.quantile(.98)), labels={"taxa": "aberturas por 100 mil hab."},
                   title="Taxa de abertura por 100 mil habitantes, por UF e ano (use o controle deslizante)")
fi.update_geos(fitbounds="locations", visible=False); fi.write_html(OUT / "a_interativo_mapa_por_ano.html", include_plotlyjs="cdn")

# ---------------------------------------------------------------- desempenho
b = pd.read_csv(RAIZ / "benchmarks/resultados.csv")
for col in ["Tempo_s", "tempo_servidor_ms", "latencia_rede_ms", "shuffle_mb", "tarefas"]: b[col] = pd.to_numeric(b[col], errors="coerce")
med = lambda d: d.Tempo_s.iloc[1:].median()
cons = b[b.Experimento == "CONSULTAS"]; T = cons.groupby(["consulta", "Tecnologia"]).apply(med).unstack()
nome = {"spark_sql_recorte": "Spark SQL", "supabase_postgres": "Supabase (PostgreSQL)", "mongodb_atlas": "MongoDB Atlas"}; cor = {"Spark SQL": LARANJA, "Supabase (PostgreSQL)": AZUL, "MongoDB Atlas": VERDE}
fig, ax = plt.subplots(figsize=(9.5, 3.8)); qs = [f"Q{i:02d}" for i in range(1, 11)]; w = .27
for i, (k, nm) in enumerate(nome.items()): ax.bar(np.arange(10) + (i - 1) * w, [T.loc[x, k] for x in qs], w, label=nm, color=cor[nm])
ax.set_yscale("log"); ax.set_xticks(range(10)); ax.set_xticklabels(qs); ax.set_ylabel("tempo (s, escala log)"); ax.legend(frameon=False, ncol=3)
ax.set_title("Nos agregados, o MongoDB parece mais rápido porque a latência é menor (27 × 225 ms)"); salvar("p1_tempo_por_consulta", "Fonte: benchmarks/resultados.csv; mediana das 4 execuções após a fria; serviços gratuitos.")

srv = cons[cons.Tecnologia.isin(["supabase_postgres", "mongodb_atlas"])].dropna(subset=["tempo_servidor_ms"]).groupby(["consulta", "Tecnologia"]).tempo_servidor_ms.last().unstack()
fig, ax = plt.subplots(figsize=(9, 3.6)); fq = ["Q01", "Q02", "Q07", "Q10"]; x = np.arange(len(fq))
ax.bar(x - .2, [srv.loc[k, "supabase_postgres"] for k in fq], .4, color=AZUL, label="Supabase (PostgreSQL)"); ax.bar(x + .2, [srv.loc[k, "mongodb_atlas"] for k in fq], .4, color=VERDE, label="MongoDB Atlas")
ax.set_xticks(x); ax.set_xticklabels(fq); ax.set_ylabel("tempo no servidor (ms)"); ax.legend(frameon=False)
r = np.mean([srv.loc[k, "mongodb_atlas"] / srv.loc[k, "supabase_postgres"] for k in fq]); ax.set_title(f"No servidor, o PostgreSQL é em média {r:.1f}× mais rápido que o MongoDB nas consultas sobre a fato")
salvar("p2_tempo_servidor", "Fonte: EXPLAIN ANALYZE (PostgreSQL) e explain(executionStats) (MongoDB); recorte de 394.503 estabelecimentos.")

e = b[b.Experimento == "ESCALA"].groupby("Executores").apply(med); sp = e.iloc[0] / e
fig, ax = plt.subplots(figsize=(6.5, 4)); ax.plot(sp.index.astype(int), sp.values, "o-", color=AZUL, lw=2, label="medido"); ax.plot([1, 2, 3], [1, 2, 3], "--", color=CINZA, label="ideal")
ax.set_xlabel("executores Spark (1 núcleo cada)"); ax.set_ylabel("speedup (×)"); ax.set_xticks([1, 2, 3]); ax.legend(frameon=False)
ax.set_title(f"Com 3 executores o Spark fica {sp.iloc[-1]:.1f}× mais rápido (eficiência {sp.iloc[-1]/3*100:.0f}%)"); salvar("p3_speedup_executores", "Fonte: benchmarks/resultados.csv (ESCALA); 1 nó, YARN com 4,2 GB; 3 pontos apenas.")

fsck = (RAIZ / "reports/fsck_hdfs.txt").read_text(); tam = {}; atual = None
for ln in fsck.splitlines():
    if ln.startswith("== "): atual = ln[3:]
    elif "Total size" in ln and atual and atual not in tam and not re.search(r"Total size:\s+0 B", ln): tam[atual] = int(re.search(r"(\d+) B", ln).group(1))
meta = pd.read_csv(RAIZ / "data/bronze/metadados_coleta.csv"); csv_gb = meta[meta.arquivo.str.startswith("Estab")].bytes_csv.sum() / 1e9
itens = [("CSV (Estabelecimentos, todas as épocas)", csv_gb), ("Bronze Parquet", tam["/datalake/bronze/estabelecimentos"] / 1e9), ("Silver Parquet (limpa e integrada)", tam["/datalake/silver/estabelecimentos"] / 1e9), ("Gold Parquet (DW)", tam["/datalake/gold"] / 1e9)]
fig, ax = plt.subplots(figsize=(8, 3.4)); ax.barh([i[0] for i in itens][::-1], [i[1] for i in itens][::-1], color=[VERDE, VERDE, AZUL, CINZA]); ax.set_xlabel("tamanho (GB)")
for i, (n, g) in enumerate(itens[::-1]): ax.text(g, i, f" {g:.2f} GB", va="center")
ax.set_title(f"O Parquet reduz os dados em {(1 - itens[1][1] / itens[0][1]) * 100:.0f}% ({itens[0][1]:.1f} GB de CSV → {itens[1][1]:.1f} GB)"); salvar("p4_tamanho_por_formato", "Fonte: hdfs fsck e metadados da coleta.")

sg = b[(b.Experimento == "CONSULTAS") & b.Tecnologia.isin(["spark_sql_gold", "spark_sql_silver"])].groupby(["consulta", "Tecnologia"]).apply(med).unstack()
pares = [("Q01", "S01", "aberturas por ano"), ("Q06", "S06", "% baixados por coorte"), ("Q07", "S07", "mediana até a baixa")]
fig, ax = plt.subplots(figsize=(7.5, 3.8)); x = np.arange(3)
ax.bar(x - .2, [sg.loc[s, "spark_sql_silver"] for _, s, _ in pares], .4, color=AZUL, label="Silver (tabela achatada)"); ax.bar(x + .2, [sg.loc[g, "spark_sql_gold"] for g, _, _ in pares], .4, color=LARANJA, label="Gold (estrela/agregados)")
ax.set_xticks(x); ax.set_xticklabels([p[2] for p in pares]); ax.set_ylabel("tempo (s)"); ax.legend(frameon=False)
ax.set_title(f"A Gold só ganha onde há agregado pronto: {sg.loc['S06','spark_sql_silver']/sg.loc['Q06','spark_sql_gold']:.1f}× na Q06, mas perde na Q01 pelo join"); salvar("p5_silver_x_gold", "Fonte: benchmarks/resultados.csv; 73,8 milhões de linhas; Spark SQL no YARN.")

ex = b[b.Experimento.isin(["FORMATO", "PARTICAO", "JOIN"])].groupby(["Experimento", "Tecnologia", "Formato", "Fração_dados"]).apply(med).reset_index(name="t")
rot = [("CSV (1 arquivo)", ex[(ex.Experimento == "FORMATO") & (ex.Formato == "csv")].t.iloc[0]), ("Parquet (1 arquivo)", ex[(ex.Experimento == "FORMATO") & (ex.Formato == "parquet")].t.iloc[0]),
       ("Sem poda de partição", ex[ex.Fração_dados.str.contains("sem poda", na=False)].t.iloc[0]), ("Com poda de partição", ex[ex.Fração_dados.str.contains("com poda", na=False)].t.iloc[0]),
       ("Sort-merge join", ex[ex.Tecnologia == "spark_sort_merge_join"].t.iloc[0]), ("Broadcast join", ex[ex.Tecnologia == "spark_broadcast_join"].t.iloc[0])]
fig, ax = plt.subplots(figsize=(8.5, 3.8)); ax.barh([r[0] for r in rot][::-1], [r[1] for r in rot][::-1], color=[VERDE, CINZA, VERDE, CINZA, VERDE, CINZA]); ax.set_xlabel("tempo (s)")
ax.set_title(f"Poda de partição ({rot[2][1]/rot[3][1]:.0f}×) e Parquet ({rot[0][1]/rot[1][1]:.1f}×) trazem os maiores ganhos no Spark; o broadcast ({rot[4][1]/rot[5][1]:.1f}×) é modesto"); salvar("p6_formato_poda_join", "Fonte: benchmarks/resultados.csv; mediana de 4 execuções após a fria.")
print(sorted(p.name for p in OUT.iterdir()))
