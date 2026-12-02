"""Painel: abertura de estabelecimentos no Brasil (CNPJ, 2015–2025) — Gold publicada no Supabase (PostgreSQL) e no MongoDB Atlas.

Executar:  streamlit run app/streamlit_app.py
Os filtros (período, UF, porte) são aplicados NA CONSULTA ao banco (WHERE / $match), nunca depois de trazer os dados.
Os números são iguais nas duas fontes (mesmo recorte; validado em mongodb/pipelines.py e supabase/rodar_consultas.py).
"""
import json, os, time
from pathlib import Path
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

AQUI = Path(__file__).resolve().parent
st.set_page_config(page_title="Aberturas de empresas no Brasil", page_icon="📊", layout="wide")
CORES = {"supabase": "#2a6fdb", "atlas": "#1e8e5a", "spark": "#e8710a"}
FONTES = {"Supabase (PostgreSQL)": "supabase", "MongoDB Atlas": "atlas"}
SECOES = {"A": "Agricultura, pecuária e pesca", "B": "Indústrias extrativas", "C": "Indústrias de transformação", "D": "Eletricidade e gás",
          "E": "Água, esgoto e resíduos", "F": "Construção", "G": "Comércio e reparação de veículos", "H": "Transporte e armazenagem",
          "I": "Alojamento e alimentação", "J": "Informação e comunicação", "K": "Financeiras e seguros", "L": "Atividades imobiliárias",
          "M": "Profissionais, científicas e técnicas", "N": "Administrativas e complementares", "O": "Administração pública", "P": "Educação",
          "Q": "Saúde humana e serviços sociais", "R": "Artes, cultura e esporte", "S": "Outros serviços", "T": "Serviços domésticos", "U": "Organismos internacionais"}
REGIOES = {"Norte": ["AC", "AM", "AP", "PA", "RO", "RR", "TO"], "Nordeste": ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
           "Sudeste": ["ES", "MG", "RJ", "SP"], "Sul": ["PR", "RS", "SC"], "Centro-Oeste": ["DF", "GO", "MS", "MT"]}
PORTES = ["Microempresa", "Empresa de pequeno porte", "Demais", "Não informado"]
RODAPE = "Fonte: Receita Federal (CNPJ, competência 2026-10) e IBGE; tratamento próprio (Parte 1/2 do projeto). Contagens da fato = recorte de 1% dos estabelecimentos; taxas usam a base inteira."


def _area(anel): return sum((x2 - x1) * (y2 + y1) for (x1, y1), (x2, y2) in zip(anel, anel[1:] + anel[:1])) / 2   # > 0: sentido horário

def corrigir_sentido(geo):
    """Plotly/D3 exigem anel externo no sentido horário e buracos no anti-horário; o GeoJSON do IBGE vem ao contrário (mapa sai todo pintado)."""
    def ajusta(pol):
        return [a if (_area([tuple(c[:2]) for c in a]) > 0) == (i == 0) else a[::-1] for i, a in enumerate(pol)]
    for f in geo["features"]:
        g = f["geometry"]; g["coordinates"] = [ajusta(p) for p in g["coordinates"]] if g["type"] == "MultiPolygon" else ajusta(g["coordinates"])
    return geo

# --------------------------------------------------------------------------- segredos e conexões
def segredo(chave, padrao=None):
    try:
        if chave in st.secrets: return st.secrets[chave]
    except Exception: pass
    if os.environ.get(chave): return os.environ[chave]
    try:
        from dotenv import dotenv_values
        return dotenv_values(AQUI.parent / ".env").get(chave) or padrao
    except Exception: return padrao

def exigir(chave):
    v = segredo(chave)
    if not v: raise RuntimeError(f"o segredo {chave} não está configurado (Streamlit Cloud: Manage app > Settings > Secrets)")
    return v

@st.cache_resource(show_spinner=False)
def conexao_pg():
    import psycopg
    return psycopg.connect(exigir("SUPABASE_DB_URL_PAINEL"), autocommit=True, connect_timeout=20)

def pg():
    con = conexao_pg()
    if con.closed: conexao_pg.clear(); con = conexao_pg()
    return con

@st.cache_resource(show_spinner=False)
def banco_mongo():
    from pymongo import MongoClient
    extra = {}
    try:
        import certifi; extra["tlsCAFile"] = certifi.where()    # certificados raiz explícitos (corrige falhas de TLS em hospedagens)
    except Exception: pass
    return MongoClient(exigir("MONGODB_URI_PAINEL"), serverSelectionTimeoutMS=30000, connectTimeoutMS=20000, **extra)[segredo("MONGODB_DB", "dw_cnpj")]

# --------------------------------------------------------------------------- consultas (mesmas colunas nas duas fontes)
def _where_pg(f):
    w, p = ["f.ano_inicio BETWEEN %s AND %s"], [f["ano_ini"], f["ano_fim"]]
    if f["ufs"]: w.append("g.uf = ANY(%s)"); p.append(list(f["ufs"]))
    if f["portes"]: w.append("pf.porte_empresa = ANY(%s)"); p.append(list(f["portes"]))
    return " AND ".join(w), p

def _match_mongo(f):
    m = {"tempo.ano": {"$gte": f["ano_ini"], "$lte": f["ano_fim"]}}
    if f["ufs"]: m["local.uf"] = {"$in": list(f["ufs"])}
    if f["portes"]: m["perfil.porte_empresa"] = {"$in": list(f["portes"])}
    return m

JOINS_PG = ("FROM dw.fact_estabelecimento f JOIN dw.dim_geografia g ON g.sk_geografia = f.sk_geografia "
            "JOIN dw.dim_perfil pf ON pf.sk_perfil = f.sk_perfil JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo_inicio "
            "JOIN dw.dim_cnae c ON c.sk_cnae = f.sk_cnae")

def _pg(sql, params, cols):
    with pg().cursor() as cur:
        cur.execute(sql, params); rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=cols)
    for c in df.columns:
        if df[c].dtype == object:
            try: df[c] = pd.to_numeric(df[c])
            except Exception: pass
    return df

def consulta(nome, fonte, f):
    """executa uma consulta nomeada na fonte escolhida; devolve (DataFrame, segundos)."""
    t0 = time.perf_counter()
    if fonte == "supabase":
        where, p = _where_pg(f)
        if nome == "kpis":
            df = _pg(f"SELECT COUNT(*), COUNT(*) FILTER (WHERE f.flag_baixada), COUNT(DISTINCT g.uf), COUNT(*) FILTER (WHERE pf.porte_empresa = 'Microempresa') {JOINS_PG} WHERE {where}", p, ["total", "baixados", "ufs", "micro"])
        elif nome == "serie":
            df = _pg(f"SELECT t.ano_mes, COUNT(*) {JOINS_PG} WHERE {where} GROUP BY t.ano_mes ORDER BY t.ano_mes", p, ["ano_mes", "n"])
        elif nome == "secao":
            df = _pg(f"SELECT c.cnae_secao, COUNT(*) {JOINS_PG} WHERE {where} AND c.cnae_secao IS NOT NULL GROUP BY c.cnae_secao ORDER BY 2 DESC", p, ["secao", "n"])
        elif nome == "porte":
            df = _pg(f"SELECT pf.porte_empresa, COUNT(*), COUNT(*) FILTER (WHERE f.flag_baixada) {JOINS_PG} WHERE {where} AND pf.porte_empresa IS NOT NULL GROUP BY pf.porte_empresa ORDER BY 2 DESC", p, ["porte", "n", "baixados"])
        elif nome == "coorte":
            df = _pg(f"SELECT f.ano_inicio, COUNT(*), COUNT(*) FILTER (WHERE f.flag_baixada) {JOINS_PG} WHERE {where} GROUP BY f.ano_inicio ORDER BY 1", p, ["ano", "n", "baixados"])
        elif nome == "taxa_uf":
            w2, p2 = ["ano BETWEEN %s AND %s"], [f["ano_ini"], f["ano_fim"]]
            if f["ufs"]: w2.append("uf = ANY(%s)"); p2.append(list(f["ufs"]))
            df = _pg(f"SELECT uf, SUM(aberturas), SUM(populacao), SUM(aberturas) * 100000.0 / NULLIF(SUM(populacao), 0) FROM dw.agg_aberturas_uf_ano_taxa WHERE {' AND '.join(w2)} GROUP BY uf ORDER BY uf", p2, ["uf", "aberturas", "populacao", "taxa_100mil"])
        elif nome == "ufs":
            df = _pg("SELECT DISTINCT uf FROM dw.dim_geografia ORDER BY uf", [], ["uf"])
    else:
        db = banco_mongo(); E = db["estabelecimentos"]; m = _match_mongo(f)
        if nome == "kpis":
            r = list(E.aggregate([{"$match": m}, {"$group": {"_id": None, "total": {"$sum": 1}, "baixados": {"$sum": {"$cond": ["$flag_baixada", 1, 0]}},
                 "ufs": {"$addToSet": "$local.uf"}, "micro": {"$sum": {"$cond": [{"$eq": ["$perfil.porte_empresa", "Microempresa"]}, 1, 0]}}}}]))
            df = pd.DataFrame([{"total": r[0]["total"], "baixados": r[0]["baixados"], "ufs": len(r[0]["ufs"]), "micro": r[0]["micro"]}] if r else [{"total": 0, "baixados": 0, "ufs": 0, "micro": 0}])
        elif nome == "serie":
            df = pd.DataFrame(list(E.aggregate([{"$match": m}, {"$group": {"_id": "$tempo.ano_mes", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}, {"$project": {"_id": 0, "ano_mes": "$_id", "n": 1}}])), columns=["ano_mes", "n"])
        elif nome == "secao":
            m2 = dict(m, **{"cnae.cnae_secao": {"$ne": None}})
            df = pd.DataFrame(list(E.aggregate([{"$match": m2}, {"$group": {"_id": "$cnae.cnae_secao", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}, {"$project": {"_id": 0, "secao": "$_id", "n": 1}}])), columns=["secao", "n"])
        elif nome == "porte":
            m2 = dict(m, **{"perfil.porte_empresa": {"$in": list(f["portes"])} if f["portes"] else {"$ne": None}})
            df = pd.DataFrame(list(E.aggregate([{"$match": m2}, {"$group": {"_id": "$perfil.porte_empresa", "n": {"$sum": 1}, "baixados": {"$sum": {"$cond": ["$flag_baixada", 1, 0]}}}},
                 {"$sort": {"n": -1}}, {"$project": {"_id": 0, "porte": "$_id", "n": 1, "baixados": 1}}])), columns=["porte", "n", "baixados"])
        elif nome == "coorte":
            df = pd.DataFrame(list(E.aggregate([{"$match": m}, {"$group": {"_id": "$tempo.ano", "n": {"$sum": 1}, "baixados": {"$sum": {"$cond": ["$flag_baixada", 1, 0]}}}},
                 {"$sort": {"_id": 1}}, {"$project": {"_id": 0, "ano": "$_id", "n": 1, "baixados": 1}}])), columns=["ano", "n", "baixados"])
        elif nome == "taxa_uf":
            m2 = {"ano": {"$gte": f["ano_ini"], "$lte": f["ano_fim"]}}
            if f["ufs"]: m2["uf"] = {"$in": list(f["ufs"])}
            df = pd.DataFrame(list(db["agg_aberturas_uf_ano_taxa"].aggregate([{"$match": m2}, {"$group": {"_id": "$uf", "aberturas": {"$sum": "$aberturas"}, "populacao": {"$sum": "$populacao"}}},
                 {"$project": {"_id": 0, "uf": "$_id", "aberturas": 1, "populacao": 1, "taxa_100mil": {"$multiply": [{"$divide": ["$aberturas", "$populacao"]}, 100000]}}}, {"$sort": {"uf": 1}}])),
                 columns=["uf", "aberturas", "populacao", "taxa_100mil"])
        elif nome == "ufs":
            df = pd.DataFrame({"uf": sorted(E.distinct("local.uf"))})
    return df, time.perf_counter() - t0

@st.cache_data(ttl=600, show_spinner=False)
def consulta_cache(nome, fonte, ano_ini, ano_fim, ufs, portes):
    return consulta(nome, fonte, {"ano_ini": ano_ini, "ano_fim": ano_fim, "ufs": ufs, "portes": portes})

# --------------------------------------------------------------------------- barra lateral: fonte e filtros
st.sidebar.title("Filtros")
fonte_nome = st.sidebar.radio("Fonte dos dados", list(FONTES), help="Os números são iguais nas duas fontes (mesmo recorte).")
fonte = FONTES[fonte_nome]
ano_ini, ano_fim = st.sidebar.slider("Período (ano de abertura)", 2015, 2025, (2015, 2025))
regioes = st.sidebar.multiselect("Região", list(REGIOES), help="Atalho para escolher as UFs de uma região")
ufs_disp = sorted(sum(REGIOES.values(), [])) + ["EX"]
ufs_sel = st.sidebar.multiselect("UF", ufs_disp, default=[])
ufs = tuple(sorted(set(ufs_sel) | {u for r in regioes for u in REGIOES[r]}))
portes = tuple(st.sidebar.multiselect("Porte da empresa", PORTES))
st.sidebar.caption("Filtros aplicados na consulta ao banco. Respostas ficam em cache por 10 minutos.")

def limpar(msg):   # remove endereços de conexão (com senha) de qualquer mensagem de erro exibida
    import re
    return re.sub(r"(postgres(ql)?|mongodb(\+srv)?)://\S+", "<conexão omitida>", str(msg))[:400]

def q(nome):
    try:
        return consulta_cache(nome, fonte, ano_ini, ano_fim, ufs, portes)
    except Exception as e:
        st.error(f"Falha ao consultar {fonte_nome}: {type(e).__name__}: {limpar(e)}"); st.stop()

def selo(segundos): st.caption(f"Fonte: **{fonte_nome}** · tempo da consulta: **{segundos:.2f} s** (a 1ª execução; em cache nas seguintes)")

st.title("Aberturas de estabelecimentos no Brasil, 2015–2025")
aba1, aba2, aba3 = st.tabs(["Visão geral", "Análises", "Desempenho"])

# --------------------------------------------------------------------------- 1. visão geral
with aba1:
    k, tk = q("kpis"); k = k.iloc[0]; total = int(k["total"]); baix = int(k["baixados"])
    c = st.columns(4)
    c[0].metric("Estabelecimentos (recorte)", f"{total:,}".replace(",", "."))
    c[1].metric("Já baixados", f"{(baix / total * 100 if total else 0):.1f}%")
    c[2].metric("UFs no filtro", int(k["ufs"]))
    c[3].metric("Microempresas", f"{(int(k['micro']) / total * 100 if total else 0):.1f}%")
    selo(tk)
    s, ts = q("serie")
    if len(s):
        pico = s.loc[s.n.idxmax()]; num = f"{int(pico.n):,}".replace(",", ".")
        eleicao = pico.ano_mes[:4] in ("2016", "2020", "2024") and pico.ano_mes[5:] in ("07", "08", "09", "10")
        titulo = (f"O pico no filtro, em {pico.ano_mes} ({num}), é efeito da eleição municipal: a maioria são CNPJs de candidatos a cargo eletivo"
                  if eleicao else f"O pico de aberturas no filtro foi em {pico.ano_mes} ({num} estabelecimentos no recorte)")
        fig = px.line(s, x="ano_mes", y="n", labels={"ano_mes": "mês de abertura", "n": "estabelecimentos no recorte"}, title=titulo)
        fig.update_layout(title_font_size=15)
        fig.update_traces(line_color=CORES[fonte]); st.plotly_chart(fig, use_container_width=True); selo(ts)
    with st.expander("Conferir que as duas fontes dão o mesmo número"):
        if st.button("Comparar Supabase × Atlas neste filtro"):
            a, _ = consulta("kpis", "supabase", {"ano_ini": ano_ini, "ano_fim": ano_fim, "ufs": ufs, "portes": portes})
            b, _ = consulta("kpis", "atlas", {"ano_ini": ano_ini, "ano_fim": ano_fim, "ufs": ufs, "portes": portes})
            st.dataframe(pd.concat([a.assign(fonte="Supabase"), b.assign(fonte="MongoDB Atlas")]).set_index("fonte"))
            st.success("Iguais nas duas fontes." if a.equals(b) else "Diferença encontrada.")
    st.caption(RODAPE)

# --------------------------------------------------------------------------- 2. análises
with aba2:
    modo = st.radio("Taxa de abertura por 100 mil habitantes", ["Média anual no período", f"Somente o último ano do período ({ano_fim})"], horizontal=True)
    if modo.startswith("Média"):
        t_uf, tt = q("taxa_uf"); rotulo = f"em média por ano, {ano_ini}–{ano_fim}"
    else:
        try: t_uf, tt = consulta_cache("taxa_uf", fonte, ano_fim, ano_fim, ufs, portes)
        except Exception as e: st.error(f"Falha ao consultar {fonte_nome}: {type(e).__name__}: {limpar(e)}"); st.stop()
        rotulo = f"em {ano_fim}"
    if len(t_uf):
        cod = pd.read_csv(AQUI / "dados" / "uf_codigos.csv", dtype=str)
        t_uf = t_uf.merge(cod, on="uf", how="left"); top = t_uf.sort_values("taxa_100mil", ascending=False).iloc[0]
        geo = corrigir_sentido(json.load(open(AQUI / "dados" / "malha_uf.geojson")))
        num = f"{top.taxa_100mil:,.0f}".replace(",", ".")
        fig = px.choropleth(t_uf.dropna(subset=["cod_uf"]), geojson=geo, locations="cod_uf", featureidkey="properties.codarea", color="taxa_100mil",
                            color_continuous_scale="YlOrRd", hover_name="uf", hover_data={"cod_uf": False, "taxa_100mil": ":,.0f"},
                            labels={"taxa_100mil": "por 100 mil hab./ano"}, title=f"{top.uf} tem a maior taxa de abertura {rotulo}: {num} por 100 mil hab. ao ano")
        fig.update_geos(fitbounds="locations", visible=False)
        fig.update_layout(height=560, margin=dict(l=0, r=0, t=60, b=0), title_font_size=16, coloraxis_colorbar=dict(title="por 100 mil<br>hab./ano"))
        st.plotly_chart(fig, use_container_width=True); selo(tt)
        st.caption("A taxa usa a base inteira (não o recorte). Inclui CNPJs de candidatos a cargo eletivo, que elevam os anos de eleição (2016, 2020 e 2024).")
    col1, col2 = st.columns(2)
    sc, tsc = q("secao")
    if len(sc):
        sc["setor"] = sc.secao.map(SECOES); sc = sc.head(10).sort_values("n")
        fig = px.bar(sc, x="n", y="setor", orientation="h", labels={"n": "estabelecimentos no recorte", "setor": ""},
                     title=f"{sc.iloc[-1].setor} concentra o maior número de aberturas")
        fig.update_traces(marker_color=CORES[fonte]); col1.plotly_chart(fig, use_container_width=True); col1.caption(f"{fonte_nome} · {tsc:.2f} s")
    pt, tpt = q("porte")
    if len(pt):
        pt["pct_baixados"] = pt.baixados / pt.n * 100
        fig = px.bar(pt, x="porte", y="pct_baixados", labels={"porte": "porte da empresa", "pct_baixados": "% já baixados"},
                     title="Percentual de estabelecimentos já baixados, por porte")
        fig.update_traces(marker_color=CORES[fonte]); col2.plotly_chart(fig, use_container_width=True); col2.caption(f"{fonte_nome} · {tpt:.2f} s")
    co, tco = q("coorte")
    if len(co):
        co["pct_baixados"] = co.baixados / co.n * 100
        fig = px.bar(co, x="ano", y="pct_baixados", labels={"ano": "ano de abertura (coorte)", "pct_baixados": "% já baixados"},
                     title=f"{co.iloc[0].pct_baixados:.0f}% dos abertos em {int(co.iloc[0].ano)} já foram baixados, contra {co.iloc[-1].pct_baixados:.0f}% dos de {int(co.iloc[-1].ano)}")
        fig.update_traces(marker_color=CORES[fonte]); st.plotly_chart(fig, use_container_width=True); selo(tco)
    st.caption(RODAPE)

# --------------------------------------------------------------------------- 3. desempenho
with aba3:
    r = pd.read_csv(AQUI / "dados" / "resultados.csv")
    for c_ in ["Tempo_s", "tempo_servidor_ms", "latencia_rede_ms"]: r[c_] = pd.to_numeric(r[c_], errors="coerce")
    cons = r[(r.Experimento == "CONSULTAS") & (r.Tecnologia.isin(["spark_sql_recorte", "supabase_postgres", "mongodb_atlas"]))]
    med = cons.groupby(["consulta", "Tecnologia"]).Tempo_s.apply(lambda s: s.iloc[1:].median()).reset_index()
    COR_TEC = {"Spark SQL": CORES["spark"], "Supabase": CORES["supabase"], "MongoDB Atlas": CORES["atlas"]}
    nomes = {"spark_sql_recorte": "Spark SQL", "supabase_postgres": "Supabase", "mongodb_atlas": "MongoDB Atlas"}; med["tecnologia"] = med.Tecnologia.map(nomes)
    fig = px.bar(med, x="consulta", y="Tempo_s", color="tecnologia", barmode="group", log_y=True, color_discrete_map=COR_TEC, labels={"Tempo_s": "tempo (s, escala log)", "consulta": ""},
                 title="Nas consultas sobre agregados o tempo total é dominado pela latência de rede, não pelo banco")
    fig.update_yaxes(tickvals=[0.03, 0.1, 0.3, 1], ticktext=["0,03", "0,1", "0,3", "1"], minor=dict(showgrid=False)); fig.update_layout(title_font_size=15)
    st.plotly_chart(fig, use_container_width=True)
    srv = cons[cons.Tecnologia.isin(["supabase_postgres", "mongodb_atlas"])].dropna(subset=["tempo_servidor_ms"]).groupby(["consulta", "Tecnologia"]).tempo_servidor_ms.last().reset_index()
    srv["tecnologia"] = srv.Tecnologia.map(nomes)
    fig = px.bar(srv, x="consulta", y="tempo_servidor_ms", color="tecnologia", barmode="group", log_y=True, color_discrete_map=COR_TEC, labels={"tempo_servidor_ms": "tempo no servidor (ms, escala log)", "consulta": ""},
                 title="No servidor, o PostgreSQL é mais rápido que o MongoDB nas consultas sobre a fato")
    fig.update_yaxes(tickvals=[0.1, 1, 10, 100, 1000], ticktext=["0,1", "1", "10", "100", "1.000"], minor=dict(showgrid=False)); fig.update_layout(title_font_size=15)
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Barras ausentes: o servidor levou ≈ 0 ms (abaixo da resolução da medição); nessas consultas o tempo total é só latência de rede.")
    esc = r[r.Experimento == "ESCALA"].groupby("Executores").Tempo_s.apply(lambda s: s.iloc[1:].median()).reset_index()
    if len(esc):
        esc["speedup"] = esc.Tempo_s.iloc[0] / esc.Tempo_s
        fig = px.line(esc, x="Executores", y="speedup", markers=True, color_discrete_sequence=[CORES["spark"]], labels={"speedup": "speedup (×)", "Executores": "executores Spark"},
                      title=f"Com 3 executores o Spark fica {esc.speedup.iloc[-1]:.1f}× mais rápido (ideal: 3×)")
        fig.add_trace(go.Scatter(x=esc.Executores, y=esc.Executores / esc.Executores.iloc[0], mode="lines", line=dict(dash="dash"), name="ideal"))
        st.plotly_chart(fig, use_container_width=True)
    st.caption("Medianas das 4 execuções após a fria. Fonte: benchmarks/resultados.csv (serviços gratuitos, um único horário do dia). " + RODAPE)
