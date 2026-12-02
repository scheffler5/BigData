"""Apresentação de 15 min (Partes 1 e 2): reports/apresentacao.pptx. Números lidos dos artefatos."""
import json
from pathlib import Path
import pandas as pd
from pptx import Presentation
from pptx.util import Inches, Pt, Emu
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN

R = Path(__file__).resolve().parents[1]; M = R / "benchmarks/spark_export/meta"; BE = R / "benchmarks"; F2 = R / "reports/figuras_p2"; F1 = R / "reports/figuras"
fmt = lambda x: f"{x:,.0f}".replace(",", ".")
bz, val = json.load(open(M / "bronze_resumo.json")), json.load(open(M / "silver_validacao.json")); gd = json.load(open(M / "gold_resumo.json"))
b = pd.read_csv(BE / "resultados.csv"); b["Tempo_s"] = pd.to_numeric(b.Tempo_s, errors="coerce")
med = lambda d: d.Tempo_s.iloc[1:].median()
_e = b[b.Experimento == "ESCALA"].assign(ex=lambda d: pd.to_numeric(d.Executores)); esc = {n: med(_e[_e.ex == n]) for n in (1, 2, 3)}
ts = pd.read_csv(BE / "tamanho_supabase.csv").bytes.iloc[0] / 1e6; ta = pd.read_csv(BE / "tamanho_atlas.csv").set_index("metrica").mb["dados+indices"]
AZUL, LARANJA, VERDE, CINZA, ESC = RGBColor(0x2A, 0x6F, 0xDB), RGBColor(0xE8, 0x71, 0x0A), RGBColor(0x1E, 0x8E, 0x5A), RGBColor(0x8A, 0x8F, 0x98), RGBColor(0x1F, 0x29, 0x37)
prs = Presentation(); prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5); LAY = prs.slide_layouts[6]

def txt(sl, x, y, w, h, texto, tam=20, cor=ESC, negrito=False, alinh=None):
    tb = sl.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h)); tf = tb.text_frame; tf.word_wrap = True
    for i, linha in enumerate(texto if isinstance(texto, list) else [texto]):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph(); p.text = linha; p.font.size = Pt(tam); p.font.color.rgb = cor; p.font.bold = negrito; p.space_after = Pt(6)
        if alinh: p.alignment = alinh
    return tb
def slide(titulo, nota=""):
    s = prs.slides.add_slide(LAY); txt(s, .6, .35, 12.1, 1.0, titulo, 28, ESC, True)
    barra = s.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(.6), Inches(1.3), Inches(1.2), Inches(.06)); barra.fill.solid(); barra.fill.fore_color.rgb = LARANJA; barra.line.fill.background()
    if nota: s.notes_slide.notes_text_frame.text = nota
    return s
def caixa(s, x, y, w, h, texto, cor=AZUL, tam=14):
    c = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h)); c.fill.solid(); c.fill.fore_color.rgb = cor; c.line.fill.background()
    tf = c.text_frame; tf.word_wrap = True; tf.text = texto; tf.paragraphs[0].font.size = Pt(tam); tf.paragraphs[0].font.color.rgb = RGBColor(255, 255, 255); tf.paragraphs[0].alignment = PP_ALIGN.CENTER; return c
def img(s, caminho, x, y, w): s.shapes.add_picture(str(caminho), Inches(x), Inches(y), width=Inches(w))

s = prs.slides.add_slide(LAY); txt(s, .8, 2.2, 11.7, 1.5, "Empresas brasileiras (CNPJ): abertura de estabelecimentos em Big Data", 38, ESC, True)
txt(s, .8, 4.0, 11.7, 1, ["Partes 1 e 2: coleta, Spark/Hadoop, data warehouse, Supabase × MongoDB Atlas e painel", "Fonte: Receita Federal (dados.gov.br) + IBGE"], 20, CINZA)
s.notes_slide.notes_text_frame.text = "Abertura (30 s): problema, base e a pergunta central da Parte 2."

s = slide("A pergunta: quando vale o processamento distribuído e qual modelo serve melhor?", "1 min.")
txt(s, .6, 1.7, 12, 4.8, [f"• Base: Cadastro Nacional da Pessoa Jurídica, {fmt(bz['estabelecimentos_linhas'])} estabelecimentos e {fmt(bz['empresas_linhas'])} empresas (competência 2026-10)",
     "• Parte 1: coleta automatizada, EDA, limpeza e visualizações (recorte 2015–2025, 39,3 M de linhas)",
     "• Parte 2: HDFS + Spark (Bronze → Silver → Gold), DW em esquema estrela, Supabase (relacional) e MongoDB Atlas (documentos), painel Streamlit e benchmarks",
     "• Pergunta central: para esta base e estas consultas, quando o distribuído compensa e qual armazenamento serve melhor ao consumo analítico?"], 20)

s = slide("Parte 1: um achado muda a leitura dos dados", "2 min. Mostrar o gráfico: os picos de 4 em 4 anos são candidatos.")
img(s, F2 / "a1_serie_longa.png", .6, 1.6, 12.1)
txt(s, .6, 6.3, 12, 1, "62% das aberturas de set/2020 (72% em ago/2016, 53% em ago/2024) são CNPJs de candidatos a cargo eletivo; sem eles a série é suave. Jan/2025 (~585 mil) segue sem explicação.", 14, CINZA)

s = slide("Arquitetura medalhão no HDFS, com serviço em nuvem", "1,5 min.")
for i, (t, c) in enumerate([("Fonte oficial\nReceita + IBGE", CINZA), ("Bronze\nbruto, intacto\n73,8 M linhas", LARANJA), ("Silver\nPySpark: limpa,\ntipa, integra", AZUL), ("Gold\nesquema estrela\n+ agregados", VERDE)]):
    caixa(s, .6 + i * 3.15, 1.9, 2.8, 1.5, t, c, 16)
for i in range(3): txt(s, 3.35 + i * 3.15, 2.35, .4, .5, "→", 28, ESC)
caixa(s, 3.8, 4.3, 2.7, 1.0, "Supabase (PostgreSQL)\nesquema estrela", AZUL, 14); caixa(s, 6.8, 4.3, 2.7, 1.0, "MongoDB Atlas\ndocumentos", VERDE, 14); caixa(s, 9.8, 4.3, 2.7, 1.0, "Painel Streamlit", LARANJA, 14)
txt(s, .6, 5.8, 12, 1.4, ["Hadoop 3.4.1 + Spark 3.5.6 em Docker (WSL2), 1 nó, YARN 4,2 GB, replicação 1 · hdfs fsck: HEALTHY em todas as camadas",
     "Parquet reduz o CSV em 79% (17,2 → 3,7 GB)"], 14, CINZA)

s = slide("A Silver em Spark reproduz a Parte 1 sem diferença", "1 min.")
txt(s, .6, 1.7, 6.3, 4.5, [f"• {fmt(val['linhas_2015_2025_spark'])} linhas em 2015–2025: idêntico à Parte 1", f"• {val['diferencas_ano_uf']} diferenças em todas as combinações ano × UF",
     "• Uma chave repetida em Empresas gerava 33 divergências: regra passou a preferir o porte informado", "• Schema explícito evita perder zeros à esquerda (inferência lê CNPJ como inteiro)",
     "• Por faixa de anos: o shuffle do join com 70 M de empresas encheu o disco numa só passada"], 17)
img(s, F2 / "p4_tamanho_por_formato.png", 7.0, 1.8, 5.8)

s = slide("Data warehouse: 1 estabelecimento por linha, 5 dimensões", "1 min.")
caixa(s, 5.2, 3.0, 2.9, 1.3, "fact_estabelecimento\n73,8 M linhas", ESC, 16)
for (x, y, t) in [(.6, 1.7, "dim_tempo (2 papéis)"), (4.9, 1.5, "dim_geografia"), (9.2, 1.7, "dim_cnae"), (1.4, 5.0, "dim_situacao"), (8.5, 5.0, "dim_perfil")]: caixa(s, x, y, 3.2, .9, t, AZUL, 15)
txt(s, .6, 6.2, 12, 1, "Medidas: qtd (aditiva) · capital (NÃO aditiva) · dias até a baixa (semi-aditiva) · 5 agregados · integridade referencial: 0 órfãos", 14, CINZA)

s = slide("Camada de serviço: mesmo recorte, dois modelos", "1,5 min.")
txt(s, .6, 1.7, 6, 4.8, ["Recorte: 1,0% dos estabelecimentos de 2015–2025 (394.503), hash do CNPJ; dimensões e agregados completos.", "",
     f"Supabase (PostgreSQL): {ts:.0f} MB de 500, carga em ~1 min, PK/FK e índices.", f"Atlas (M0): {ta:.0f} MB lógicos de 512, carga em ~12 min, documentos desnormalizados.", "",
     "Embutir × referenciar: não duplicamos descrições longas (873 → 634 B por documento).", "10 consultas: resultados idênticos em Spark SQL, PostgreSQL e MongoDB."], 16)
img(s, F2 / "p2_tempo_servidor.png", 6.8, 1.8, 6.0)

s = slide("Desempenho: quem é mais rápido depende do que se mede", "2 min. Latência vs servidor.")
img(s, F2 / "p1_tempo_por_consulta.png", .5, 1.6, 7.3); img(s, F2 / "p6_formato_poda_join.png", 7.7, 1.7, 5.3)
txt(s, .6, 5.6, 12.2, 1.5, ["Agregados: servidor ≈ 0 ms; o tempo total é latência (Atlas 27 ms × Supabase 225 ms).", "Poda de partição 10,6× e Parquet 2,9× são os maiores ganhos no Spark; speedup com 3 executores: " + f"{esc[1]/esc[3]:.1f}× (ideal 3×)."], 15, CINZA)

CAP = R / "reports/capturas"
s = slide("Painel publicado: Supabase e Atlas lado a lado", "Demo ao vivo no endereço abaixo; capturas como reserva.")
txt(s, .6, 1.5, 12, .5, "https://bigdata-ia4bpxzhcdhxknsnarahug.streamlit.app", 15, AZUL, True)
for i, (nome, x) in enumerate([("1_visao_geral_supabase", .5), ("4_analises_mapa", 6.8)]):
    if (CAP / f"{nome}.png").exists(): img(s, CAP / f"{nome}.png", x, 2.1, 6.0)
s = slide("Painel Streamlit (demo ao vivo)", "2 min. Mostrar: seletor de fonte, filtros, mapa, aba de desempenho. Acessar o painel na véspera (Supabase pausa após 7 dias).")
txt(s, .6, 1.7, 12, 4.5, ["• Seletor Supabase × Atlas: os números são os mesmos (botão de conferência)", "• Filtros (período, região/UF, porte) aplicados na consulta ao banco, não depois",
     "• 3 abas: visão geral, análises (mapa coroplético) e desempenho (a partir do resultados.csv)", "• Tempo e fonte de cada consulta na tela; cache com TTL; credenciais em st.secrets; login somente leitura",
     "• Teste automatizado: números idênticos nas duas fontes em 3 combinações de filtro"], 19)

s = slide("Recomendação para esta base", "1,5 min.")
txt(s, .6, 1.7, 12, 4.8, ["• Distribuído: em uma máquina não compensou. O DuckDB limpou 39 M de linhas em ~1 min; o Spark levou ~19 min para 73,8 M (comparação indicativa). O ganho do Spark é de escala, que 1 nó não mede.",
     "• Banco de serviço: PostgreSQL (Supabase): SQL padrão, joins eficientes, menor espaço e menor tempo de servidor nas consultas sobre a fato.", "• MongoDB: bom para documentos completos por chave; aqui as agregações pesaram contra e o M0 impõe limites (32 MB, sem disco).",
     "• DW: valeu onde há agregado pronto (3,3× na Q06); custou um join nas contagens simples."], 18)

s = slide("Limitações e próximos passos", "1 min.")
txt(s, .6, 1.7, 12, 4.8, ["• Viés de estoque; aberturas ≠ empresas; recorte de 1% na camada de serviço; serviços gratuitos e um único horário de medição.", "• Cluster de 1 nó (sem redundância), arquivos pequenos (blocos de 0,7 MB), WSL2 sobre Windows Home.",
     "• Não verificados: picos de 2004/2008/2012; pico de jan/2025 sem explicação.", "• Próximos passos: modelar a probabilidade de baixa (sobrevivência/Cox), séries por UF, CNAE secundário, mais nós para medir escala."], 18)
prs.save(R / "reports/apresentacao.pptx"); print("slides:", len(prs.slides))
