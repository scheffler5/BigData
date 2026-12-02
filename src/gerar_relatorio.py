"""Gera reports/relatorio.md e relatorio.html a partir dos artefatos produzidos (sem números digitados à mão)."""
import base64
import json
import re
import sys
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as cfg  # noqa: E402

F = "figuras"
meta = pd.read_csv(cfg.BRONZE / "metadados_coleta.csv")
res = json.load(open(cfg.BRONZE / "metadados_resumo.json"))
bench = pd.read_csv(cfg.BRONZE / "benchmark_csv_parquet.csv")
log = pd.read_csv(cfg.SILVER / "log_limpeza.csv")
mes = pd.read_parquet(cfg.GOLD / "aberturas_mensal.parquet")
uf = pd.read_parquet(cfg.GOLD / "aberturas_uf_ano.parquet")
con = duckdb.connect(); con.execute("PRAGMA memory_limit='3GB'"); con.execute("PRAGMA threads=2")
S = f"read_parquet('{cfg.SILVER}/estabelecimentos/**/*.parquet', hive_partitioning=true)"

n_silver = con.execute(f"SELECT count(*) FROM {S}").fetchone()[0]
est = meta[meta.arquivo.str.startswith("Estabelecimentos")]
emp = meta[meta.arquivo.str.startswith("Empresas")]
n_bronze = int(est.linhas_gravadas_recorte.sum())
csv_gb, pq_gb = est.bytes_csv.sum() / 1e9, est.bytes_parquet.sum() / 1e9
b_csv, b_pq = bench.iloc[0], bench.iloc[1]

anual = mes.groupby("ano").aberturas.sum()
pico_m = mes.loc[mes.aberturas.idxmax()]
_c = con.execute(f"SELECT ano_mes_inicio ym, count(*) n, count(*) FILTER (WHERE natureza_juridica ILIKE '%Candidato%') c FROM read_parquet('{cfg.SILVER}/estabelecimentos/**/*.parquet', hive_partitioning=true) GROUP BY 1").df()
_c["sem_c"] = _c.n - _c.c; _pc = _c.loc[_c.n.idxmax()]; _ps = _c.loc[_c.sem_c.idxmax()]
piv = mes.pivot(index="ano", columns="mes", values="aberturas")
sazon = (piv.div(piv.mean(axis=1), axis=0)).mean()
nomes = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
ano_ref = 2025
t = uf[uf.ano == ano_ref].sort_values("aberturas_por_100mil", ascending=False)
t15 = uf[uf.ano == 2015].set_index("uf").aberturas_por_100mil
cres = ((t.set_index("uf").aberturas_por_100mil / t15 - 1) * 100).sort_values(ascending=False)

q = lambda sql: con.execute(sql).df()  # noqa: E731
integr = q(f"""SELECT 100.0*count(*) FILTER (WHERE cod_municipio_ibge IS NOT NULL AND NOT flag_exterior)
                      /count(*) FILTER (WHERE NOT flag_exterior) mun,
                      100.0*count(*) FILTER (WHERE NOT flag_sem_empresa)/count(*) emp FROM {S}""").iloc[0]
sec = q(f"""SELECT cnae_secao_nome s, count(*) n FROM {S} WHERE cnae_secao_nome IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 3""")
sec_pct = (sec.n / q(f"SELECT count(*) n FROM {S} WHERE cnae_secao_nome IS NOT NULL").n[0] * 100).round(1)
surv = q(f"""SELECT ano_inicio ano, 100.0*count(*) FILTER (WHERE cod_situacao_cadastral='08')/count(*) pct FROM {S} GROUP BY 1 ORDER BY 1""").set_index("ano").pct
med_dias = q(f"""SELECT porte_empresa p, median(dias_ate_baixa) d FROM {S} WHERE dias_ate_baixa IS NOT NULL AND porte_empresa IS NOT NULL GROUP BY 1""").set_index("p").d
porte = q(f"SELECT porte_empresa p, count(*) n FROM {S} WHERE porte_empresa IS NOT NULL GROUP BY 1").set_index("p").n
porte_pct = (porte / porte.sum() * 100).round(1)
nat = q(f"""SELECT natureza_juridica s, count(*) n FROM {S} WHERE natureza_juridica IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 3""")
mf = q(f"SELECT tipo_estabelecimento t, count(*) n FROM {S} GROUP BY 1").set_index("t").n
cap_med = q(f"SELECT median(capital_social) m FROM {S} WHERE NOT flag_capital_outlier").m[0]

def tabela_md(df):
    cab = "| " + " | ".join(map(str, df.columns)) + " |\n|" + "---|" * len(df.columns) + "\n"
    return cab + "\n".join("| " + " | ".join(str(v) for v in r) + " |" for r in df.itertuples(index=False))

log_tab = log[log.problema != "Total tratado"][["problema", "decisao", "justificativa", "linhas_afetadas"]].copy()
log_tab["linhas_afetadas"] = log_tab.linhas_afetadas.map(lambda x: f"{x:,}".replace(",", "."))
log_tab.columns = ["Problema", "Decisão", "Justificativa", "Linhas afetadas"]

md = f"""# Empresas brasileiras (CNPJ): a dinâmica de abertura de estabelecimentos, 2015–2025
**Projeto final de Big Data — Etapa 1** · Fonte: Receita Federal via dados.gov.br · Integração: IBGE

## 1. Contexto e perguntas
O Cadastro Nacional da Pessoa Jurídica (CNPJ) é publicado mensalmente como dados abertos e permite acompanhar a criação e o fechamento de negócios no país. Este trabalho constrói uma base tratada de **estabelecimentos abertos entre 2015 e 2025** e a usa para responder:

1. Como evoluiu o número de aberturas e há sazonalidade mensal?
2. Quais UFs têm a maior taxa de abertura por 100 mil habitantes?
3. Quais setores (seções CNAE) concentram as aberturas?
4. Qual a proporção de estabelecimentos já baixados por ano de abertura e em quanto tempo, por porte?
5. Como se distribuem porte, natureza jurídica e capital social?

## 2. Fonte e volume
- **Fonte oficial:** Receita Federal do Brasil, conjunto *Cadastro Nacional da Pessoa Jurídica – CNPJ* (https://dados.gov.br), competência **{cfg.COMPETENCIA}**; licença: dados abertos (Decreto 8.777/2016). Segunda fonte: IBGE (Localidades, SIDRA 6579/4709, Malhas).
- **Coleta automatizada** (`src/coleta.py`): {res['arquivos']} arquivos, {res['gb_zip']:.2f} GB em ZIP, {res['gb_csv']:.2f} GB de CSV descompactado, {res['linhas_lidas']:,} linhas lidas (todas as épocas); **{n_bronze:,} estabelecimentos no recorte 2015–2025** e {int(emp.linhas_lidas.sum()):,} empresas, 30 e 7 colunas.
- **Parquet:** os estabelecimentos passaram de {csv_gb:.1f} GB (CSV, todas as épocas) para **{pq_gb:.2f} GB** (Parquet zstd, só o recorte). No benchmark controlado (mesmo recorte, agregação por UF), o Parquet ficou **{b_pq.reducao_tamanho_pct:.0f}% menor** ({b_csv.tamanho_mb:,.0f} → {b_pq.tamanho_mb:,.0f} MB) e a leitura **{b_pq.speedup_leitura_x:.0f}× mais rápida** ({b_csv.tempo_leitura_agg_s:.2f} s → {b_pq.tempo_leitura_agg_s:.2f} s).
- **Dificuldades da fonte:** (i) migração do repositório em 2025 (URL antiga retorna 404; acesso por WebDAV com token público); (ii) CSV sem cabeçalho, com aspas duplicadas dentro dos campos e **codificação mista** (latin-1 estrito falha); (iii) arquivos de Estabelecimentos e Empresas **não alinhados** por `cnpj_basico`, exigindo coleta completa para integrar; (iv) código de município da RFB diferente do IBGE; (v) IBGE sem estimativa de população para 2023 (interpolada).

## 3. Principais problemas de qualidade e decisões
Priorizados na EDA (`notebooks/projeto_cnpj.ipynb`, Seção 2.6). Base final: **{n_silver:,} linhas** ({n_bronze - n_silver:,} removidas do bronze). Integração: **{integr.mun:.2f}%** dos estabelecimentos (fora o exterior) ligados a município IBGE e **{integr.emp:.2f}%** a Empresas.

{tabela_md(log_tab)}

## 4. Resultados
**P1 — Tendência e sazonalidade.** O recorte soma {int(anual.sum()):,} aberturas. O ano mais forte foi **{anual.idxmax()}** ({anual.max():,}) e o mais fraco **{anual.idxmin()}** ({anual.min():,}); o pico mensal bruto foi {pico_m.ano_mes_inicio} ({int(pico_m.aberturas):,}), mas **{_pc.c/_pc.n*100:.0f}% dessas aberturas são candidatos a cargo eletivo** (CNPJs criados em ano de eleição); sem eles, o máximo foi {_ps.ym} ({int(_ps.sem_c):,}). O índice sazonal médio é máximo em **{nomes[int(sazon.idxmax())-1]}** ({sazon.max():.2f}) e mínimo em **{nomes[int(sazon.idxmin())-1]}** ({sazon.min():.2f}).

![Série mensal]({F}/v01_serie_mensal.png)
![Sazonalidade]({F}/v02_sazonalidade.png)

**P2 — Geografia.** Em {ano_ref}, as maiores taxas por 100 mil habitantes foram {', '.join(f'{r.uf} ({r.aberturas_por_100mil:,.0f})' for r in t.head(3).itertuples())}; as menores, {', '.join(f'{r.uf} ({r.aberturas_por_100mil:,.0f})' for r in t.tail(3).itertuples())}. A maior variação da taxa 2015→{ano_ref} foi em **{cres.index[0]}** ({cres.iloc[0]:+.0f}%). Usar taxas (e não contagens) evita que SP domine o mapa só por tamanho.

![Taxa por UF]({F}/v03_uf_taxa.png)
![Mapa]({F}/v04_mapa_uf.png)

**P3 — Setores.** As três seções CNAE com mais aberturas são {'; '.join(f'{s} ({p}%)' for s, p in zip(sec.s, sec_pct))}.

![Setores]({F}/v05_setores.png)

**P4 — Sobrevivência.** A proporção já baixada cai dos anos antigos para os recentes: {', '.join(f'{a}: {v:.0f}%' for a, v in surv.items() if a in (2015, 2020, 2025))}. Mediana de dias até a baixa por porte: {', '.join(f'{p} = {d:,.0f}' for p, d in med_dias.items())}. *Atenção:* coortes recentes têm menos tempo de exposição, o que baixa mecanicamente a proporção.

![Sobrevivência]({F}/v08_sobrevivencia.png)
![Duração por porte]({F}/v06_duracao_porte.png)

**P5 — Perfil.** Porte: {', '.join(f'{p} {v}%' for p, v in porte_pct.items())}. Naturezas mais comuns: {'; '.join(nat.s)}. {int(mf.get('Matriz', 0)):,} matrizes e {int(mf.get('Filial', 0)):,} filiais. Mediana do capital social (sem outliers): R$ {cap_med:,.0f}.

![Porte e tipo]({F}/v09_porte_tipo.png)
![Relação população-aberturas]({F}/v07_populacao_aberturas.png)
![Correlação]({F}/v10_correlacao_silver.png)

**Efeito da limpeza.**

![Antes e depois]({F}/v11_antes_depois.png)

## 5. Limitações
- **Viés de estoque:** a base é uma fotografia de {cfg.COMPETENCIA}; estabelecimentos baixados há muitos anos podem ter sido removidos da fonte, subestimando aberturas dos primeiros anos que não sobreviveram.
- **Casamento de município por nome** (a RFB não usa código IBGE): grafias divergentes deixam parte dos municípios sem correspondência (ver log).
- **População 2023** interpolada; população por município de 2015–2021 vem de estimativas revisadas pelo IBGE.
- **Aberturas ≠ empresas:** conta estabelecimentos (matrizes e filiais); MEI e empresas informais têm tratamento específico não explorado aqui.
- Campos de endereço e contato foram descartados por privacidade, o que impede análises de microlocalização.

## 6. Próximos passos (Parte 2)
Modelar a **probabilidade de baixa** (sobrevivência/Kaplan-Meier e regressão de Cox) por setor, porte e município; prever aberturas mensais por UF com séries temporais; usar o CNAE secundário e a tabela de Sócios/Simples para enriquecer o perfil; escalar o pipeline para todos os anos da base.
"""

cfg.REPORTS.mkdir(exist_ok=True)
(cfg.REPORTS / "relatorio.md").write_text(md, encoding="utf-8")

# HTML autossuficiente (imagens embutidas) — pode ser impresso como PDF pelo navegador
def para_html(m: str) -> str:
    import html
    out, tabela = [], []
    for linha in m.splitlines():
        if linha.startswith("|"):
            tabela.append(linha); continue
        if tabela:
            rows = [r for r in tabela if not re.match(r"^\|(\s*-+\s*\|)+$", r)]
            h = "<table>" + "".join(
                "<tr>" + "".join((f"<th>{c.strip()}</th>" if i == 0 else f"<td>{c.strip()}</td>") for c in r.strip("|").split("|")) + "</tr>"
                for i, r in enumerate(rows)) + "</table>"
            out.append(h); tabela = []
        s = html.escape(linha, quote=False)
        s = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", s); s = re.sub(r"\*(.+?)\*", r"<i>\1</i>", s)
        s = re.sub(r"`(.+?)`", r"<code>\1</code>", s)
        mimg = re.match(r"!\[(.*?)\]\((.*?)\)", linha)
        if mimg:
            p = cfg.REPORTS / mimg.group(2)
            if p.exists():
                out.append(f'<img alt="{mimg.group(1)}" src="data:image/png;base64,{base64.b64encode(p.read_bytes()).decode()}">')
            continue
        if linha.startswith("# "): out.append(f"<h1>{s[2:]}</h1>")
        elif linha.startswith("## "): out.append(f"<h2>{s[3:]}</h2>")
        elif linha.startswith("- "): out.append(f"<li>{s[2:]}</li>")
        elif re.match(r"^\d+\. ", linha): out.append("<li>" + re.sub(r"^\d+\. ", "", s) + "</li>")
        elif linha.strip(): out.append(f"<p>{s}</p>")
    return out and "\n".join(out)

css = ("body{font:11pt/1.45 -apple-system,Segoe UI,Helvetica,sans-serif;max-width:820px;margin:2rem auto;padding:0 1rem;color:#222}"
       "h1{font-size:20pt}h2{font-size:14pt;border-bottom:1px solid #ddd;padding-bottom:.2rem;margin-top:1.6rem}"
       "img{max-width:100%;margin:.4rem 0}table{border-collapse:collapse;font-size:8.5pt;margin:.6rem 0}"
       "td,th{border:1px solid #ccc;padding:3px 6px;vertical-align:top}th{background:#f2f4f7}"
       "@media print{body{margin:0;max-width:none}h2{page-break-after:avoid}img{page-break-inside:avoid}}")
(cfg.REPORTS / "relatorio.html").write_text(
    f'<!doctype html><html lang="pt-BR"><meta charset="utf-8"><title>Relatório CNPJ</title><style>{css}</style><body>{para_html(md)}</body></html>',
    encoding="utf-8")
print("Relatório gerado em", cfg.REPORTS)
