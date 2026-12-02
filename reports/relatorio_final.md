# Empresas brasileiras (CNPJ): abertura de estabelecimentos em Big Data, 2015–2025
**Projeto final de Big Data — Partes 1 e 2** · Fonte: Receita Federal (dados.gov.br) + IBGE · Competência 2026-10

## 1. Resumo
Construímos um pipeline completo sobre o Cadastro Nacional da Pessoa Jurídica: coleta automatizada, limpeza, processamento distribuído com **Hadoop/Spark** (arquitetura medalhão: Bronze, Silver, Gold), um **data warehouse em esquema estrela** publicado no **Supabase (PostgreSQL)** e no **MongoDB Atlas**, um **painel Streamlit** e testes de desempenho. A base tem **73.809.379 estabelecimentos** e 70.517.438 empresas (todas as épocas), mais IBGE.
As três conclusões principais: **(1)** a Silver em Spark reproduz a Parte 1 sem diferença (39.347.584 linhas em 2015–2025, 0 divergências por ano×UF), e as 10 consultas analíticas dão **resultados idênticos** em Spark SQL, PostgreSQL e MongoDB; **(2)** para este volume em **uma só máquina o processamento distribuído não se pagou** (o DuckDB limpou 39 M de linhas em 68 s; o Spark levou 19 min para 73,8 M, num cluster limitado a 4,2 GB), e o speedup com 3 executores foi 2.2×; **(3)** para o consumo analítico, o **modelo relacional (PostgreSQL)** foi mais simples de consultar, mais compacto (147 MB contra 363 MB lógicos) e mais rápido no servidor (3.5× nas consultas sobre a fato) que o de documentos.
Um achado de dados muda a leitura da Parte 1: **os picos de aberturas a cada 4 anos são CNPJs de candidatos a cargos eletivos** (62% das aberturas de set/2020), não crescimento de negócios.

## 2. Contexto e perguntas de pesquisa
P1 tendência e sazonalidade das aberturas; P2 taxa por 100 mil habitantes por UF; P3 composição setorial (CNAE); P4 sobrevivência por coorte e porte; P5 perfil (porte, natureza, capital). A Parte 2 acrescenta a pergunta central: **para esta base e estas consultas, quando vale usar processamento distribuído e qual modelo de armazenamento (relacional ou de documentos) serve melhor ao consumo analítico?**

## 3. Parte 1 resumida
- **Fonte e volume:** Receita Federal, repositório Nextcloud (acesso por WebDAV), 26 arquivos; 6,80 GB de ZIP → 22,7 GB de CSV → 3,22 GB de Parquet; formatos: CSV `;`, latin-1 com codificação mista, aspas duplicadas e quebras de linha em campos.
- **Problemas e decisões** (log completo no repositório): datas zeradas → nulo; estabelecimentos no exterior marcados; código de município da RFB ≠ IBGE (casamento por UF + nome normalizado, 40.789 sem correspondência); capital extremo marcado (54.382 linhas > R$ 1 bi); campos pessoais descartados (LGPD).
- **Achado revisado:** 1,58 milhão de CNPJs são candidatos a cargo eletivo (CNAE de organizações políticas); 72% das aberturas de ago/2016, 62% de set/2020 e 53% de ago/2024. As séries e a composição setorial da Parte 1 foram refeitas **sem candidatos**.

![Série mensal revisada](figuras/v01_serie_mensal.png)

## 4. Arquitetura da Parte 2
**Ambiente:** Hadoop 3.4.1 (HDFS + YARN) e Spark 3.5.6 em Docker no servidor Windows 11 (Ryzen 7 8845HS, 31 GB) via WSL2, acesso SSH sobre Tailscale pessoal; YARN com 4,2 GB; 1 DataNode, replicação 1; Java 11. Reprodução: `hdfs/docker-compose.yml`.
| Camada | Conteúdo | Tamanho (HDFS) | Arquivos / blocos |
|---|---|---|---|
| Bronze — originais | 26 ZIPs intactos (`competencia=2026-10`) | 6.80 GB | 26 / 64 |
| Bronze — Parquet | 73.809.379 estabelecimentos por `ano_inicio` + 70.517.438 empresas | 4.84 GB | 1.060 / 1.062 |
| Silver | limpa, tipada, integrada ao IBGE, por `ano_inicio`/`uf` (2.345 partições) | 1.63 GB | 2.345 / 2.345 |
| Gold | esquema estrela + 5 agregados | 1.22 GB | 1.790 / 1.778 |
`hdfs fsck`: HEALTHY em todas as camadas. **Camada de serviço:** Gold → Supabase e Atlas (recorte). **Escolha do DW:** fica na Gold do HDFS (recomendado no enunciado): recalculável da Silver, sem duplicar dados, com poda por `ano_inicio`.
**Bronze:** coleta adaptada (`spark/coleta_hdfs.py`, idempotente, retomável); schema explícito (`StructType`) — a inferência leu `cnpj_basico` como inteiro, perdendo zeros à esquerda, sem ganho de tempo (5.3 × 5.3 s).
**Silver:** todas as regras da Parte 1 em PySpark (tipagem, decodificação, duplicados com janela, flags, broadcast join do IBGE), por faixa de anos com retomada. **Validação:** 39.347.584 linhas em 2015–2025, **0 diferenças** contra a Parte 1 por ano×UF. Uma discrepância inicial (33 estabelecimentos de SP) vinha de uma **chave repetida em `Empresas`** (uma linha sem porte, outra com porte `05`); a regra passou a preferir o porte informado.

## 5. Modelo dimensional
Processo: abertura/ciclo de vida de estabelecimentos; **granularidade:** 1 estabelecimento (CNPJ de 14 dígitos). Fato `fact_estabelecimento` (73.809.379 linhas) e 5 dimensões com chaves substitutas: `dim_tempo` (49.673, **papéis início e situação**), `dim_geografia` (5.566, município/UF/região, com membros para exterior e "município não identificado" herdando a região da UF), `dim_cnae` (1.343), `dim_situacao` (68), `dim_perfil` (227). Medidas: `qtd_estabelecimentos` (aditiva), `capital_social_empresa` (**não aditiva**: repete por estabelecimento da mesma empresa), `dias_ate_baixa` (semi-aditiva). Cinco agregados (taxa por 100 mil por UF e município, setor, sobrevivência por coorte). Integridade: fato sem dimensão = 0 em todas. Diagrama: `docs/modelo_dimensional.md`.
**10 consultas** (`warehouse/consultas.sql`) respondem às P1–P4 e a duas novas (crescimento por região; mediana de capital por natureza). Em Spark SQL sobre a Gold completa, levam de 0,1 a 5 s.
Defeitos que a validação pegou: (i) uma UF se partia em duas linhas nos agregados (município sem correspondência virava "região não identificada") — corrigido; (ii) 18.180 linhas da fato sem chave de situação (join com motivo vazio) — corrigido com junção null-safe.

## 6. Camada de serviço
**Recorte (igual nos dois bancos):** amostra proporcional de **1,0%** (394.503 estabelecimentos de 2015–2025, hash determinístico do CNPJ); dimensões e agregados completos (taxas usam a base inteira). Razão: limites de 500 MB (Supabase Free) e 512 MB (Atlas M0). Com 1,5% o Atlas passava de 400 MB e foi refeito.
**Supabase:** esquema `dw` (`supabase/schema.sql`): PKs, FKs, índices na fato e filtros, 3 visões materializadas, papel somente leitura. Carga por `COPY`: **63 s** (8.923 linhas/s na fato); **147 MB** ocupados. Login do painel sem permissão de escrita (testado: INSERT/CREATE/DELETE/UPDATE bloqueados).
**Atlas:** coleção `estabelecimentos` **desnormalizada** (`tempo`, `local`, `cnae`, `situacao`, `perfil` embutidos), `agg_*` e `populacao`/`dim_*` **referenciadas**; índices compostos (`tempo.ano`+`local.uf`, etc.). **Embutir × referenciar:** embutimos o que filtra e agrupa (códigos e rótulos curtos); não duplicamos em cada documento as descrições longas (CNAE, motivo, nome da UF), que ficam em `dim_*` para `$lookup` — com tudo embutido o documento média 873 B e estourava o limite; com a poda, 634 B. Carga: **723 s** (1.125 docs/s na fato); 363 MB lógicos (dados 308 + índices 56), 58 MB em disco comprimidos.
**Validação:** as 10 consultas (6+ exigidas como pipelines; fizemos as 10) retornam **os mesmos números** nas três plataformas. No M0, `$sort`/`$group` estouram 32 MB sem usar disco: as medianas exatas (Q07, Q10) exigiram `$sortArray` e agrupamento prévio de valores distintos.
**Relacional × documentos:** o PostgreSQL manteve o esquema estrela e SQL quase idêntico ao do Spark; o MongoDB tornou as consultas sobre a fato mais trabalhosas e custou 2.5× o espaço lógico. Detalhes: `docs/comparacao_modelos.md`.

## 7. Resultados analíticos
![Série longa com e sem candidatos](figuras_p2/a1_serie_longa.png)
![Mapa de calor UF × ano](figuras_p2/a2_mapa_calor_uf_ano.png)
![Mapa coroplético 2025](figuras_p2/a3_mapa_uf_2025.png)
![Composição setorial sem candidatos](figuras_p2/a4_composicao_setorial.png)
![Sobrevivência por coorte](figuras_p2/a5_sobrevivencia_coorte.png)
![Municípios com maior taxa](figuras_p2/a6_municipios_top.png)
Visualização interativa: `reports/figuras_p2/a_interativo_mapa_por_ano.html`. **Painel Streamlit** (`app/streamlit_app.py`): seletor Supabase/Atlas, filtros de período, região/UF e porte **aplicados na consulta ao banco**, 3 abas (visão geral, análises com mapa, desempenho a partir de `resultados.csv`), tempo e fonte de cada consulta, `st.cache_data(ttl=600)`, `st.cache_resource`, credenciais em `st.secrets`. Teste automatizado (`streamlit.testing`): números **idênticos** nas duas fontes em 3 combinações de filtros, sem exceções. **Painel publicado:** https://bigdata-ia4bpxzhcdhxknsnarahug.streamlit.app. Capturas de tela (tiradas no painel publicado):
![Visão geral (fonte Supabase), com tempo e fonte de cada consulta](capturas/1_visao_geral_supabase.png)
![Conferência: as duas fontes retornam o mesmo número](capturas/2_conferencia_supabase_atlas.png)
![Mesma tela com a fonte MongoDB Atlas](capturas/3_visao_geral_atlas.png)
![Aba Análises, com o mapa coroplético da taxa por UF](capturas/4_analises_mapa.png)
![Aba Desempenho, a partir de resultados.csv](capturas/5_desempenho.png)

## 8. Testes de desempenho
**Plano:** 5 repetições por configuração, mediana e desvio-padrão das 4 últimas (a 1ª é "fria"), ações que forçam execução, caches limpos entre execuções, latência de rede medida à parte e tempo do servidor por `EXPLAIN ANALYZE`/`explain(executionStats)`, tudo em `benchmarks/resultados.csv` (260 linhas). Hardware e horário: ver o arquivo (serviços gratuitos, um único horário do dia).
| Experimento | Resultado (mediana) |
|---|---|
| CSV × Parquet (1 arquivo, Spark) | 5.56 s × **1.95 s** (2.9×); o CSV tem `multiLine` e vira 6 tarefas contra 195 |
| Tamanho (Estabelecimentos) | 17,2 GB de CSV → 3.68 GB de Parquet (−79%) |
| Poda de partições | 4.46 s sem poda × **0.42 s** com poda (10.6×) |
| Broadcast × sort-merge join | 1.27 s × 1.75 s (shuffle 0 × 14 MB); o broadcast rodou primeiro e sua 1ª execução inclui aquecimento |
| Escala (1/2/3 executores) | 18.3 / 10.1 / 8.2 s → speedup 1.82× e 2.23× |
| Silver × Gold | agregado da Gold 3.3× mais rápido (Q06); a contagem por ano é mais rápida na Silver (0.61 × 1.36 s) pelo join com `dim_tempo` |
| Spark SQL × Supabase × Atlas | tabela em `docs/comparacao_modelos.md`; latência: Supabase 225 ms, Atlas 27 ms |
![Tempo por consulta](figuras_p2/p1_tempo_por_consulta.png)
![Tempo no servidor](figuras_p2/p2_tempo_servidor.png)
![Speedup](figuras_p2/p3_speedup_executores.png)
![Tamanho por formato](figuras_p2/p4_tamanho_por_formato.png)
![Silver × Gold](figuras_p2/p5_silver_x_gold.png)
![Formato, poda e join](figuras_p2/p6_formato_poda_join.png)
**Interpretação.** Nas consultas sobre agregados, o servidor leva ≈ 0 ms nas duas bases e o tempo total é a **latência**: o Atlas parece 8× mais rápido por estar mais perto, não por ser melhor. Nas consultas sobre a fato (Q01, Q02, Q07, Q10), o **PostgreSQL é 3.5× mais rápido no servidor** (*hipótese não testada:* dimensões pequenas e índices nas FKs). O Spark paga uma sobrecarga fixa de 0,1–1 s por job, irrelevante a 73,8 M de linhas e dominante a 394 mil.

## 9. Discussão e recomendação
- **Processamento distribuído:** nesta base e em **uma máquina**, **não compensou**: o DuckDB (Parte 1) limpou 39,3 M de linhas em 68 s, enquanto o Spark levou 19 min para 73,8 M (volumes e máquinas diferentes: comparação indicativa, não controlada). O ganho do Spark é de **escala** (mais dados do que cabem em uma máquina, ou mais nós), que não pudemos medir com 1 nó; o speedup de 2.2× com 3 executores mostra ganho sublinear. Recomendação: para ≲ 100 M de linhas em Parquet, **DuckDB/Polars em uma máquina**; Spark quando o volume ou os nós justificarem.
- **Data warehouse:** o esquema estrela com agregados valeu quando há agregado pronto (Q06: 3.3×), mas custou um join a mais nas contagens simples; o benefício principal foi organizar e documentar o modelo e permitir o mesmo SQL nos três ambientes.
- **Banco de serviço:** para consumo analítico recomendamos **PostgreSQL (Supabase)**: SQL padrão, joins eficientes, 147 MB, menor tempo de servidor nas consultas sobre a fato. O **MongoDB** seria preferível se o acesso fosse a documentos completos por chave ou se os atributos variassem entre registros; aqui, as agregações pesaram contra ele e o plano M0 impõe limites rígidos.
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
