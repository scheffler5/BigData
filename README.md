# Empresas brasileiras (CNPJ) — Projeto final de Big Data (Partes 1 e 2)

Dinâmica de **abertura de estabelecimentos no Brasil (2015–2025)** a partir do Cadastro Nacional da Pessoa Jurídica
([dados.gov.br](https://dados.gov.br) / Receita Federal), integrado ao **IBGE** (municípios, população, malha de UFs).

Ciclo completo da Etapa 1: **coleta → EDA → limpeza → visualizações → relatório**.

## Estrutura
```
data/bronze/   dados brutos em Parquet (estabelecimentos/, empresas/, dominios/, ibge/) + metadados da coleta
data/silver/   base tratada (Parquet particionado por ano_inicio/uf) + log_limpeza.csv
data/gold/     agregados prontos para visualização (UF×ano, município×ano, mensal)
notebooks/     projeto_cnpj.ipynb  (coleta, EDA, limpeza, 11 visualizações)
src/           config.py · ibge.py · coleta.py · limpeza.py · build_notebook.py · gerar_relatorio.py
reports/       relatorio.md/.html (≤ 10 páginas) + figuras/
docs/          proposta.md (ficha da Semana 1) · dicionario_dados.md
```

## Como reproduzir tudo
Requisitos: Python 3.9+, ~25 GB livres em disco e conexão com a internet (download ≈ 7 GB; leva de 20 min a 1 h+).

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python src/ibge.py            # 1) IBGE: municípios, população 2015–2025, malha das UFs
python src/coleta.py          # 2) CNPJ: download + Parquet (use --amostra para um teste de ~1 GB)
python src/limpeza.py         # 3) bronze -> silver (+ log de limpeza) e tabelas gold
python src/build_notebook.py --executar   # 4) gera e executa o notebook (figuras em reports/figuras)
python src/gerar_relatorio.py             # 5) relatório em reports/relatorio.md e .html
```

A coleta é **idempotente**: reexecutar pula ZIPs já baixados e íntegros (verificação por tamanho oficial + ZIP válido),
retoma downloads interrompidos (HTTP Range) e repete falhas com backoff exponencial.
Para outra competência: `python src/coleta.py --competencia 2026-09`. O recorte (anos) fica em `src/config.py`.

## Fonte e licença
- Receita Federal do Brasil — *Cadastro Nacional da Pessoa Jurídica (CNPJ)*, dados abertos. Conjunto no portal
  https://dados.gov.br/dados/conjuntos-dados/cadastro-nacional-da-pessoa-juridica---cnpj
- IBGE — APIs de Localidades, SIDRA (tabelas 6579 e 4709) e Malhas v3.
- Uso livre com citação da fonte (Decreto 8.777/2016; ODbL conforme o portal). Colunas pessoais (telefone, e-mail,
  endereço, razão social) **não** são mantidas na camada silver.

## Observações importantes
- A Receita migrou o repositório em 2025 para um Nextcloud; o token público do compartilhamento está em `src/config.py`.
  Se mudar de novo, atualize `RFB_TOKEN`/`COMPETENCIA` (o script falha com mensagem clara se o layout mudar).
- Os arquivos `EstabelecimentosK` e `EmpresasK` **não são alinhados**: a integração exige a coleta completa.
- A base é uma fotografia do cadastro em 2026-10 (viés de sobrevivência para anos antigos).


---
# Parte 2 — Spark/Hadoop, data warehouse, Supabase × MongoDB Atlas, painel e benchmarks

**Painel publicado:** https://bigdata-ia4bpxzhcdhxknsnarahug.streamlit.app

Resultados: `reports/relatorio_final.html` (relatório integrado), `reports/apresentacao.pptx` (slides), `docs/analise_spark.md`, `docs/comparacao_modelos.md`, `docs/modelo_dimensional.md`.

## Estrutura adicionada
```
hdfs/         docker-compose.yml + imagem (Hadoop 3.4.1 + Spark 3.5.6) + scripts de acesso ao servidor (cluster.sh, ssh_servidor.sh)
spark/        coleta_hdfs.py · 01_bronze · 02_silver · 02b_validar_silver · 03_gold · 04_consultas · 05_analise_spark · 06_recorte
warehouse/    consultas.sql (10 consultas, Spark SQL) · consultas_silver.sql
supabase/     schema.sql · carregar_supabase.py · consultas.sql (PostgreSQL) · rodar_consultas.py · configurar.py
mongodb/      carregar_atlas.py · pipelines.py (10 pipelines + validação contra o Spark) · testar_conexao.py
app/          streamlit_app.py · requirements.txt · .streamlit/secrets.toml.example · dados/
benchmarks/   resultados.csv (todas as execuções) · cargas, tamanhos, saídas das consultas
notebooks/    projeto_cnpj (Parte 1 revisada) · 01_ingestao · 02_silver · 03_gold · 04_supabase_mongodb · 05_benchmarks · 06_visualizacoes
```

## Como reproduzir
**Pré-requisitos:** uma máquina com Docker (usamos um servidor Windows 11 com WSL2 e Docker Desktop), Python 3.9+, contas gratuitas no **Supabase** e no **MongoDB Atlas (M0)**. Copie `.env.example` para `.env` e preencha (o `.env` e o `secrets.toml` estão no `.gitignore`; **nunca** versione credenciais).

```bash
# 1) cluster (no servidor): sobe HDFS + YARN + Spark; o PostgreSQL local fica inativo
docker compose -f hdfs/docker-compose.yml up -d namenode datanode resourcemanager nodemanager spark
# 2) Bronze: coleta direta da Receita para o HDFS e conversão para Parquet por ano
docker compose exec spark python3 /home/hadoop/spark/coleta_hdfs.py --competencia 2026-10
docker compose exec spark spark-submit --py-files common.py 01_bronze.py
# 3) Silver (por faixa de anos, com retomada) e conferência com a Parte 1
spark-submit --py-files common.py 02_silver.py && spark-submit --py-files common.py 02b_validar_silver.py
# 4) Gold (esquema estrela + agregados), recorte, 10 consultas e experimentos
spark-submit --py-files common.py 03_gold.py && spark-submit --py-files common.py 06_recorte.py
spark-submit --py-files common.py 04_consultas.py --db gold_recorte && bash experimentos.sh
# 5) camada de serviço (no seu computador, com .env preenchido e data/gold_export/ trazido do HDFS)
python supabase/configurar.py                  # descobre o pooler e grava SUPABASE_DB_URL (pede só a senha do banco)
python supabase/carregar_supabase.py && python supabase/rodar_consultas.py
python mongodb/carregar_atlas.py && python mongodb/pipelines.py --rodar --validar
# 6) benchmarks consolidados, gráficos, notebooks, relatório e slides
python src/consolidar_benchmarks.py && python src/gerar_figuras_parte2.py && python src/build_notebooks_p2.py --executar
python src/gerar_relatorio_final.py && python src/gerar_slides.py
# 7) painel
streamlit run app/streamlit_app.py
```
Os scripts `hdfs/cluster.sh ligar|desligar` ligam e desligam os contêineres do projeto sem apagar dados (volumes nomeados). **Não use `docker compose down -v`.**

## Publicar o painel (Streamlit Community Cloud)
1. Crie um repositório no GitHub com este projeto (sem `.env` nem `secrets.toml`) e entre em https://share.streamlit.io.
2. Novo app → repositório, ramo e arquivo `app/streamlit_app.py`; dependências em `app/requirements.txt`.
3. Em *Advanced settings → Secrets*, cole as três chaves de `app/.streamlit/secrets.toml.example` com as credenciais **somente leitura** (Supabase: login `painel_app`; Atlas: usuário de leitura).
4. O Atlas deve aceitar o IP do Streamlit (Network Access); como o Streamlit Cloud não tem IP fixo, isso costuma exigir `0.0.0.0/0`: a proteção passa a ser o usuário somente leitura e a senha.
5. Acesse o painel na véspera da apresentação: o plano Free do Supabase pausa após 7 dias sem uso.

## Observações
- O enunciado cita Ngrok e também Streamlit Community Cloud; confirme com a professora qual vale.
- Medições em serviços gratuitos compartilhados e um único horário do dia; ver limitações no relatório.
