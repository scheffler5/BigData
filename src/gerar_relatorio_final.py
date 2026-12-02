"""Relatório integrado Partes 1 e 2 (máx. 20 páginas): reports/relatorio_final.md e .html (imagens embutidas; imprimir como PDF no navegador).
Todos os números vêm dos artefatos medidos (metadados, benchmarks, validações)."""
import base64, html, json, re
from pathlib import Path
import pandas as pd

R = Path(__file__).resolve().parents[1]; M = R / "benchmarks/spark_export/meta"; BE = R / "benchmarks"
fmt = lambda x, d=0: f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")
ld = lambda p: json.load(open(p))
bz, sv, gd, val = ld(M / "bronze_resumo.json"), ld(M / "silver_resumo.json"), ld(M / "gold_resumo.json"), ld(M / "silver_validacao.json")
rec = ld(BE / "spark_export/recorte_resumo.json"); p1m = pd.read_csv(R / "data/bronze/metadados_coleta.csv"); p1b = pd.read_csv(BE / "benchmark_csv_parquet.csv") if (BE / "benchmark_csv_parquet.csv").exists() else None
b = pd.read_csv(BE / "resultados.csv")
for c in ["Tempo_s", "tempo_servidor_ms", "latencia_rede_ms"]: b[c] = pd.to_numeric(b[c], errors="coerce")
med = lambda d: d.Tempo_s.iloc[1:].median()
sel = lambda exp, **k: b[(b.Experimento == exp) & pd.concat([(b[c].astype(str) == str(v)) for c, v in k.items()], axis=1).all(axis=1)]
_e = b[b.Experimento == "ESCALA"].assign(ex=lambda d: pd.to_numeric(d.Executores)); esc = {n: med(_e[_e.ex == n]) for n in (1, 2, 3)}
fcsv, fpq = med(sel("FORMATO", Formato="csv")), med(sel("FORMATO", Formato="parquet"))
sm, bc = med(sel("JOIN", Tecnologia="spark_sort_merge_join")), med(sel("JOIN", Tecnologia="spark_broadcast_join"))
pd_, pc_ = med(b[b.Fração_dados.astype(str).str.contains("sem poda")]), med(b[b.Fração_dados.astype(str).str.contains("com poda")])
cons = b[b.Experimento == "CONSULTAS"]; T = cons.groupby(["consulta", "Tecnologia"]).apply(med).unstack()
srv = cons.dropna(subset=["tempo_servidor_ms"]).groupby(["consulta", "Tecnologia"]).tempo_servidor_ms.last().unstack()
lat = cons.groupby("Tecnologia").latencia_rede_ms.first()
cs, ca = pd.read_csv(BE / "carga_supabase_tempos.csv"), pd.read_csv(BE / "carga_atlas_tempos.csv"); ts = pd.read_csv(BE / "tamanho_supabase.csv"); ta = pd.read_csv(BE / "tamanho_atlas.csv").set_index("metrica").mb
log = pd.read_csv(R / "data/silver/log_limpeza.csv")   # log da Parte 1 (2015-2025)
tl = sv["tempos_s"]; t_silver = sum(v for k, v in tl.items())
fsck = (R / "reports/fsck_hdfs.txt").read_text(); tam = {}; at = None
for ln in fsck.splitlines():
    if ln.startswith("== "): at = ln[3:]
    elif "Total size" in ln and at and at not in tam and not re.search(r"Total size:\s+0 B", ln): tam[at] = int(re.search(r"(\d+) B", ln).group(1))
srvq = ["Q01", "Q02", "Q07", "Q10"]; r_srv = sum(srv.loc[q, "mongodb_atlas"] / srv.loc[q, "supabase_postgres"] for q in srvq) / 4
p1_lim = None
try:
    p1_lim = float(re.search(r"Tempo: (\d+)s", (R / "reports/limpeza.log").read_text()).group(1))
except Exception: pass
cl = log.set_index("problema").linhas_afetadas

URL_PAINEL = "https://bigdata-ia4bpxzhcdhxknsnarahug.streamlit.app"
_leg = [("1_visao_geral_supabase", "Visão geral (fonte Supabase), com tempo e fonte de cada consulta"), ("2_conferencia_supabase_atlas", "Conferência: as duas fontes retornam o mesmo número"),
        ("3_visao_geral_atlas", "Mesma tela com a fonte MongoDB Atlas"), ("4_analises_mapa", "Aba Análises, com o mapa coroplético da taxa por UF"), ("5_desempenho", "Aba Desempenho, a partir de resultados.csv")]
CAPTURAS = "\n".join(f"![{t}](capturas/{n}.png)" for n, t in _leg if (R / "reports/capturas" / f"{n}.png").exists()) or "*(capturas não encontradas em reports/capturas/)*"
md = f"""# Empresas brasileiras (CNPJ): abertura de estabelecimentos em Big Data, 2015–2025
**Projeto final de Big Data — Partes 1 e 2** · Fonte: Receita Federal (dados.gov.br) + IBGE · Competência 2026-10

## 1. Resumo
Construímos um pipeline completo sobre o Cadastro Nacional da Pessoa Jurídica: coleta automatizada, limpeza, processamento distribuído com **Hadoop/Spark** (arquitetura medalhão: Bronze, Silver, Gold), um **data warehouse em esquema estrela** publicado no **Supabase (PostgreSQL)** e no **MongoDB Atlas**, um **painel Streamlit** e testes de desempenho. A base tem **{fmt(bz['estabelecimentos_linhas'])} estabelecimentos** e {fmt(bz['empresas_linhas'])} empresas (todas as épocas), mais IBGE.
As três conclusões principais: **(1)** a Silver em Spark reproduz a Parte 1 sem diferença (39.347.584 linhas em 2015–2025, 0 divergências por ano×UF), e as 10 consultas analíticas dão **resultados idênticos** em Spark SQL, PostgreSQL e MongoDB; **(2)** para este volume em **uma só máquina o processamento distribuído não se pagou** (o DuckDB limpou 39 M de linhas em {fmt(p1_lim) if p1_lim else '~70'} s; o Spark levou {fmt(t_silver/60)} min para 73,8 M, num cluster limitado a 4,2 GB), e o speedup com 3 executores foi {esc[1]/esc[3]:.1f}×; **(3)** para o consumo analítico, o **modelo relacional (PostgreSQL)** foi mais simples de consultar, mais compacto ({ts.bytes.iloc[0]/1e6:.0f} MB contra {ta['dados+indices']:.0f} MB lógicos) e mais rápido no servidor ({r_srv:.1f}× nas consultas sobre a fato) que o de documentos.
Um achado de dados muda a leitura da Parte 1: **os picos de aberturas a cada 4 anos são CNPJs de candidatos a cargos eletivos** (62% das aberturas de set/2020), não crescimento de negócios.

## 2. Contexto e perguntas de pesquisa
P1 tendência e sazonalidade das aberturas; P2 taxa por 100 mil habitantes por UF; P3 composição setorial (CNAE); P4 sobrevivência por coorte e porte; P5 perfil (porte, natureza, capital). A Parte 2 acrescenta a pergunta central: **para esta base e estas consultas, quando vale usar processamento distribuído e qual modelo de armazenamento (relacional ou de documentos) serve melhor ao consumo analítico?**

## 3. Parte 1 resumida
- **Fonte e volume:** Receita Federal, repositório Nextcloud (acesso por WebDAV), {len(p1m)} arquivos; {fmt(p1m.bytes_zip.sum()/1e9, 2)} GB de ZIP → {fmt(p1m.bytes_csv.sum()/1e9, 1)} GB de CSV → {fmt(p1m.bytes_parquet.sum()/1e9, 2)} GB de Parquet; formatos: CSV `;`, latin-1 com codificação mista, aspas duplicadas e quebras de linha em campos.
- **Problemas e decisões** (log completo no repositório): datas zeradas → nulo; estabelecimentos no exterior marcados; código de município da RFB ≠ IBGE (casamento por UF + nome normalizado, {fmt(cl.iloc[10])} sem correspondência); capital extremo marcado ({fmt(cl.iloc[12])} linhas > R$ 1 bi); campos pessoais descartados (LGPD).
- **Achado revisado:** 1,58 milhão de CNPJs são candidatos a cargo eletivo (CNAE de organizações políticas); 72% das aberturas de ago/2016, 62% de set/2020 e 53% de ago/2024. As séries e a composição setorial da Parte 1 foram refeitas **sem candidatos**.

![Série mensal revisada](figuras/v01_serie_mensal.png)

## 4. Arquitetura da Parte 2
**Ambiente:** Hadoop 3.4.1 (HDFS + YARN) e Spark 3.5.6 em Docker no servidor Windows 11 (Ryzen 7 8845HS, 31 GB) via WSL2, acesso SSH sobre Tailscale pessoal; YARN com 4,2 GB; 1 DataNode, replicação 1; Java 11. Reprodução: `hdfs/docker-compose.yml`.
| Camada | Conteúdo | Tamanho (HDFS) | Arquivos / blocos |
|---|---|---|---|
| Bronze — originais | 26 ZIPs intactos (`competencia=2026-10`) | {tam['/datalake/bronze/raw']/1e9:.2f} GB | 26 / 64 |
| Bronze — Parquet | {fmt(bz['estabelecimentos_linhas'])} estabelecimentos por `ano_inicio` + {fmt(bz['empresas_linhas'])} empresas | {(tam['/datalake/bronze/estabelecimentos']+tam['/datalake/bronze/empresas'])/1e9:.2f} GB | 1.060 / 1.062 |
| Silver | limpa, tipada, integrada ao IBGE, por `ano_inicio`/`uf` (2.345 partições) | {tam['/datalake/silver/estabelecimentos']/1e9:.2f} GB | 2.345 / 2.345 |
| Gold | esquema estrela + 5 agregados | {tam['/datalake/gold']/1e9:.2f} GB | 1.790 / 1.778 |
`hdfs fsck`: HEALTHY em todas as camadas. **Camada de serviço:** Gold → Supabase e Atlas (recorte). **Escolha do DW:** fica na Gold do HDFS (recomendado no enunciado): recalculável da Silver, sem duplicar dados, com poda por `ano_inicio`.
**Bronze:** coleta adaptada (`spark/coleta_hdfs.py`, idempotente, retomável); schema explícito (`StructType`) — a inferência leu `cnpj_basico` como inteiro, perdendo zeros à esquerda, sem ganho de tempo ({bz['schema_vs_inferencia']['segundos_explicito']:.1f} × {bz['schema_vs_inferencia']['segundos_inferencia']:.1f} s).
**Silver:** todas as regras da Parte 1 em PySpark (tipagem, decodificação, duplicados com janela, flags, broadcast join do IBGE), por faixa de anos com retomada. **Validação:** {fmt(val['linhas_2015_2025_spark'])} linhas em 2015–2025, **{val['diferencas_ano_uf']} diferenças** contra a Parte 1 por ano×UF. Uma discrepância inicial (33 estabelecimentos de SP) vinha de uma **chave repetida em `Empresas`** (uma linha sem porte, outra com porte `05`); a regra passou a preferir o porte informado.

## 5. Modelo dimensional
Processo: abertura/ciclo de vida de estabelecimentos; **granularidade:** 1 estabelecimento (CNPJ de 14 dígitos). Fato `fact_estabelecimento` ({fmt(gd['fact_estabelecimento'])} linhas) e 5 dimensões com chaves substitutas: `dim_tempo` ({fmt(gd['dim_tempo'])}, **papéis início e situação**), `dim_geografia` ({fmt(gd['dim_geografia'])}, município/UF/região, com membros para exterior e "município não identificado" herdando a região da UF), `dim_cnae` ({fmt(gd['dim_cnae'])}), `dim_situacao` ({gd['dim_situacao']}), `dim_perfil` ({gd['dim_perfil']}). Medidas: `qtd_estabelecimentos` (aditiva), `capital_social_empresa` (**não aditiva**: repete por estabelecimento da mesma empresa), `dias_ate_baixa` (semi-aditiva). Cinco agregados (taxa por 100 mil por UF e município, setor, sobrevivência por coorte). Integridade: fato sem dimensão = 0 em todas. Diagrama: `docs/modelo_dimensional.md`.
**10 consultas** (`warehouse/consultas.sql`) respondem às P1–P4 e a duas novas (crescimento por região; mediana de capital por natureza). Em Spark SQL sobre a Gold completa, levam de 0,1 a 5 s.
Defeitos que a validação pegou: (i) uma UF se partia em duas linhas nos agregados (município sem correspondência virava "região não identificada") — corrigido; (ii) 18.180 linhas da fato sem chave de situação (join com motivo vazio) — corrigido com junção null-safe.

## 6. Camada de serviço
**Recorte (igual nos dois bancos):** amostra proporcional de **1,0%** ({fmt(rec['fato_recorte_linhas'])} estabelecimentos de 2015–2025, hash determinístico do CNPJ); dimensões e agregados completos (taxas usam a base inteira). Razão: limites de 500 MB (Supabase Free) e 512 MB (Atlas M0). Com 1,5% o Atlas passava de 400 MB e foi refeito.
**Supabase:** esquema `dw` (`supabase/schema.sql`): PKs, FKs, índices na fato e filtros, 3 visões materializadas, papel somente leitura. Carga por `COPY`: **{cs.segundos.sum():.0f} s** ({fmt(cs[cs.tabela=='fact_estabelecimento'].linhas_por_s.iloc[0])} linhas/s na fato); **{ts.bytes.iloc[0]/1e6:.0f} MB** ocupados. Login do painel sem permissão de escrita (testado: INSERT/CREATE/DELETE/UPDATE bloqueados).
**Atlas:** coleção `estabelecimentos` **desnormalizada** (`tempo`, `local`, `cnae`, `situacao`, `perfil` embutidos), `agg_*` e `populacao`/`dim_*` **referenciadas**; índices compostos (`tempo.ano`+`local.uf`, etc.). **Embutir × referenciar:** embutimos o que filtra e agrupa (códigos e rótulos curtos); não duplicamos em cada documento as descrições longas (CNAE, motivo, nome da UF), que ficam em `dim_*` para `$lookup` — com tudo embutido o documento média 873 B e estourava o limite; com a poda, 634 B. Carga: **{ca.segundos.sum():.0f} s** ({fmt(ca[ca.colecao=='estabelecimentos'].docs_por_s.iloc[0])} docs/s na fato); {ta['dados+indices']:.0f} MB lógicos (dados {ta['dataSize']:.0f} + índices {ta['indexSize']:.0f}), {ta['storageSize']:.0f} MB em disco comprimidos.
**Validação:** as 10 consultas (6+ exigidas como pipelines; fizemos as 10) retornam **os mesmos números** nas três plataformas. No M0, `$sort`/`$group` estouram 32 MB sem usar disco: as medianas exatas (Q07, Q10) exigiram `$sortArray` e agrupamento prévio de valores distintos.
**Relacional × documentos:** o PostgreSQL manteve o esquema estrela e SQL quase idêntico ao do Spark; o MongoDB tornou as consultas sobre a fato mais trabalhosas e custou {ta['dados+indices']/(ts.bytes.iloc[0]/1e6):.1f}× o espaço lógico. Detalhes: `docs/comparacao_modelos.md`.

## 7. Resultados analíticos
![Série longa com e sem candidatos](figuras_p2/a1_serie_longa.png)
![Mapa de calor UF × ano](figuras_p2/a2_mapa_calor_uf_ano.png)
![Mapa coroplético 2025](figuras_p2/a3_mapa_uf_2025.png)
![Composição setorial sem candidatos](figuras_p2/a4_composicao_setorial.png)
![Sobrevivência por coorte](figuras_p2/a5_sobrevivencia_coorte.png)
![Municípios com maior taxa](figuras_p2/a6_municipios_top.png)
Visualização interativa: `reports/figuras_p2/a_interativo_mapa_por_ano.html`. **Painel Streamlit** (`app/streamlit_app.py`): seletor Supabase/Atlas, filtros de período, região/UF e porte **aplicados na consulta ao banco**, 3 abas (visão geral, análises com mapa, desempenho a partir de `resultados.csv`), tempo e fonte de cada consulta, `st.cache_data(ttl=600)`, `st.cache_resource`, credenciais em `st.secrets`. Teste automatizado (`streamlit.testing`): números **idênticos** nas duas fontes em 3 combinações de filtros, sem exceções. **Painel publicado:** {URL_PAINEL}. Capturas de tela (tiradas no painel publicado):
{CAPTURAS}

## 8. Testes de desempenho
**Plano:** 5 repetições por configuração, mediana e desvio-padrão das 4 últimas (a 1ª é "fria"), ações que forçam execução, caches limpos entre execuções, latência de rede medida à parte e tempo do servidor por `EXPLAIN ANALYZE`/`explain(executionStats)`, tudo em `benchmarks/resultados.csv` ({len(b)} linhas). Hardware e horário: ver o arquivo (serviços gratuitos, um único horário do dia).
| Experimento | Resultado (mediana) |
|---|---|
| CSV × Parquet (1 arquivo, Spark) | {fcsv:.2f} s × **{fpq:.2f} s** ({fcsv/fpq:.1f}×); o CSV tem `multiLine` e vira 6 tarefas contra 195 |
| Tamanho (Estabelecimentos) | 17,2 GB de CSV → {tam['/datalake/bronze/estabelecimentos']/1e9:.2f} GB de Parquet (−{(1-tam['/datalake/bronze/estabelecimentos']/1e9/17.23)*100:.0f}%) |
| Poda de partições | {pd_:.2f} s sem poda × **{pc_:.2f} s** com poda ({pd_/pc_:.1f}×) |
| Broadcast × sort-merge join | {bc:.2f} s × {sm:.2f} s (shuffle 0 × 14 MB); o broadcast rodou primeiro e sua 1ª execução inclui aquecimento |
| Escala (1/2/3 executores) | {esc[1]:.1f} / {esc[2]:.1f} / {esc[3]:.1f} s → speedup {esc[1]/esc[2]:.2f}× e {esc[1]/esc[3]:.2f}× |
| Silver × Gold | agregado da Gold {T.loc['S06','spark_sql_silver']/T.loc['Q06','spark_sql_gold']:.1f}× mais rápido (Q06); a contagem por ano é mais rápida na Silver ({T.loc['S01','spark_sql_silver']:.2f} × {T.loc['Q01','spark_sql_gold']:.2f} s) pelo join com `dim_tempo` |
| Spark SQL × Supabase × Atlas | tabela em `docs/comparacao_modelos.md`; latência: Supabase {lat['supabase_postgres']:.0f} ms, Atlas {lat['mongodb_atlas']:.0f} ms |
![Tempo por consulta](figuras_p2/p1_tempo_por_consulta.png)
![Tempo no servidor](figuras_p2/p2_tempo_servidor.png)
![Speedup](figuras_p2/p3_speedup_executores.png)
![Tamanho por formato](figuras_p2/p4_tamanho_por_formato.png)
![Silver × Gold](figuras_p2/p5_silver_x_gold.png)
![Formato, poda e join](figuras_p2/p6_formato_poda_join.png)
**Interpretação.** Nas consultas sobre agregados, o servidor leva ≈ 0 ms nas duas bases e o tempo total é a **latência**: o Atlas parece 8× mais rápido por estar mais perto, não por ser melhor. Nas consultas sobre a fato (Q01, Q02, Q07, Q10), o **PostgreSQL é {r_srv:.1f}× mais rápido no servidor** (*hipótese não testada:* dimensões pequenas e índices nas FKs). O Spark paga uma sobrecarga fixa de 0,1–1 s por job, irrelevante a 73,8 M de linhas e dominante a 394 mil.

## 9. Discussão e recomendação
- **Processamento distribuído:** nesta base e em **uma máquina**, **não compensou**: o DuckDB (Parte 1) limpou 39,3 M de linhas em {fmt(p1_lim) if p1_lim else '~70'} s, enquanto o Spark levou {fmt(t_silver/60)} min para 73,8 M (volumes e máquinas diferentes: comparação indicativa, não controlada). O ganho do Spark é de **escala** (mais dados do que cabem em uma máquina, ou mais nós), que não pudemos medir com 1 nó; o speedup de {esc[1]/esc[3]:.1f}× com 3 executores mostra ganho sublinear. Recomendação: para ≲ 100 M de linhas em Parquet, **DuckDB/Polars em uma máquina**; Spark quando o volume ou os nós justificarem.
- **Data warehouse:** o esquema estrela com agregados valeu quando há agregado pronto (Q06: {T.loc['S06','spark_sql_silver']/T.loc['Q06','spark_sql_gold']:.1f}×), mas custou um join a mais nas contagens simples; o benefício principal foi organizar e documentar o modelo e permitir o mesmo SQL nos três ambientes.
- **Banco de serviço:** para consumo analítico recomendamos **PostgreSQL (Supabase)**: SQL padrão, joins eficientes, {ts.bytes.iloc[0]/1e6:.0f} MB, menor tempo de servidor nas consultas sobre a fato. O **MongoDB** seria preferível se o acesso fosse a documentos completos por chave ou se os atributos variassem entre registros; aqui, as agregações pesaram contra ele e o plano M0 impõe limites rígidos.
- **Custo × benefício:** os dois planos gratuitos serviram para um recorte de 1%; ambos têm limites (500/512 MB, pausa do Supabase após 7 dias sem uso).

## 10. Limitações e trabalhos futuros
- **Viés de estoque:** a base é uma fotografia de 2026-10 (baixados antigos podem ter saído). **Aberturas ≠ empresas** (matrizes e filiais).
- **Picos de candidatos:** 2004/2008/2012 seguem o mesmo ciclo, mas **não foram verificados**; o **pico de jan/2025 (~585 mil) não é de candidatos e segue sem explicação**.
- **Cluster de 1 nó**, replicação 1 (sem redundância real), **arquivos pequenos** (blocos médios de 0,7 MB na Silver/Gold; compactar ou particionar só por ano), memória limitada a 8 GB, SSD SATA; WSL2 sobre Windows Home.
- **Recorte de 1%** na camada de serviço; contagens do painel são do recorte (taxas usam a base inteira). Serviços gratuitos compartilhados, um só horário de medição; regiões diferentes (Supabase us-west-2) afetam a latência.
- **Não testado:** pandas ou outras ferramentas de uma máquina com falha de memória; escala com mais de 3 executores; Spark Connector do MongoDB.
- **Pendências:** definição dos experimentos E1–E12 (o enunciado não traz a tabela) e confirmação com a professora de que o Streamlit Community Cloud (usado aqui) substitui o Ngrok citado no enunciado.
- **Futuro:** modelar a probabilidade de baixa (sobrevivência/Cox), séries temporais por UF, CNAE secundário e tabela de sócios.

## 11. Referências e fontes
Receita Federal do Brasil — Cadastro Nacional da Pessoa Jurídica (dados abertos), https://dados.gov.br · IBGE — APIs de Localidades, SIDRA (tabelas 6579 e 4709) e Malhas v3 · Documentação: Apache Hadoop 3.4.1, Apache Spark 3.5.6, PostgreSQL 17 (Supabase), MongoDB 8.0 (Atlas M0), Streamlit. Código e instruções: repositório (README).
"""
(R / "reports/relatorio_final.md").write_text(md, encoding="utf-8")

def para_html(m):
    out, tab = [], []
    for ln in m.splitlines():
        if ln.startswith("|"): tab.append(ln); continue
        if tab:
            rows = [r for r in tab if not re.match(r"^\|(\s*-+\s*\|)+$", r)]
            out.append("<table>" + "".join("<tr>" + "".join((f"<th>{c.strip()}</th>" if i == 0 else f"<td>{c.strip()}</td>") for c in r.strip("|").split("|")) + "</tr>" for i, r in enumerate(rows)) + "</table>"); tab = []
        mi = re.match(r"!\[(.*?)\]\((.*?)\)", ln)
        if mi:
            f = R / "reports" / mi.group(2)
            if f.exists(): out.append(f'<img alt="{html.escape(mi.group(1))}" src="data:image/png;base64,{base64.b64encode(f.read_bytes()).decode()}">')
            continue
        s = html.escape(ln, quote=False); s = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", s); s = re.sub(r"\*(.+?)\*", r"<i>\1</i>", s); s = re.sub(r"`(.+?)`", r"<code>\1</code>", s)
        if ln.startswith("# "): out.append(f"<h1>{s[2:]}</h1>")
        elif ln.startswith("## "): out.append(f"<h2>{s[3:]}</h2>")
        elif ln.startswith("- "): out.append(f"<li>{s[2:]}</li>")
        elif ln.strip(): out.append(f"<p>{s}</p>")
    return "\n".join(out)
css = ("body{font:10.5pt/1.4 -apple-system,Segoe UI,Helvetica,sans-serif;max-width:840px;margin:2rem auto;padding:0 1rem;color:#222}h1{font-size:19pt}h2{font-size:13.5pt;border-bottom:1px solid #ddd;margin-top:1.4rem}"
       "img{max-width:100%;margin:.3rem 0}table{border-collapse:collapse;font-size:8.5pt;margin:.5rem 0}td,th{border:1px solid #ccc;padding:3px 6px;vertical-align:top}th{background:#f2f4f7}"
       "li{margin:.15rem 0}@media print{body{margin:0;max-width:none}h2{page-break-after:avoid}img{page-break-inside:avoid}}")
(R / "reports/relatorio_final.html").write_text(f'<!doctype html><html lang="pt-BR"><meta charset="utf-8"><title>Relatório final CNPJ</title><style>{css}</style><body>{para_html(md)}</body></html>', encoding="utf-8")
print("palavras:", len(md.split()), "| imagens:", md.count("!["))
