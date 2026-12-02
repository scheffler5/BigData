# Empresas brasileiras (CNPJ): a dinâmica de abertura de estabelecimentos, 2015–2025
**Projeto final de Big Data — Etapa 1** · Fonte: Receita Federal via dados.gov.br · Integração: IBGE

## 1. Contexto e perguntas
O Cadastro Nacional da Pessoa Jurídica (CNPJ) é publicado mensalmente como dados abertos e permite acompanhar a criação e o fechamento de negócios no país. Este trabalho constrói uma base tratada de **estabelecimentos abertos entre 2015 e 2025** e a usa para responder:

1. Como evoluiu o número de aberturas e há sazonalidade mensal?
2. Quais UFs têm a maior taxa de abertura por 100 mil habitantes?
3. Quais setores (seções CNAE) concentram as aberturas?
4. Qual a proporção de estabelecimentos já baixados por ano de abertura e em quanto tempo, por porte?
5. Como se distribuem porte, natureza jurídica e capital social?

## 2. Fonte e volume
- **Fonte oficial:** Receita Federal do Brasil, conjunto *Cadastro Nacional da Pessoa Jurídica – CNPJ* (https://dados.gov.br), competência **2026-10**; licença: dados abertos (Decreto 8.777/2016). Segunda fonte: IBGE (Localidades, SIDRA 6579/4709, Malhas).
- **Coleta automatizada** (`src/coleta.py`): 26.0 arquivos, 6.80 GB em ZIP, 22.74 GB de CSV descompactado, 144,334,226.0 linhas lidas (todas as épocas); **39,347,584 estabelecimentos no recorte 2015–2025** e 70,517,438 empresas, 30 e 7 colunas.
- **Parquet:** os estabelecimentos passaram de 17.2 GB (CSV, todas as épocas) para **2.08 GB** (Parquet zstd, só o recorte). No benchmark controlado (mesmo recorte, agregação por UF), o Parquet ficou **88% menor** (7,257 → 876 MB) e a leitura **59× mais rápida** (16.56 s → 0.28 s).
- **Dificuldades da fonte:** (i) migração do repositório em 2025 (URL antiga retorna 404; acesso por WebDAV com token público); (ii) CSV sem cabeçalho, com aspas duplicadas dentro dos campos e **codificação mista** (latin-1 estrito falha); (iii) arquivos de Estabelecimentos e Empresas **não alinhados** por `cnpj_basico`, exigindo coleta completa para integrar; (iv) código de município da RFB diferente do IBGE; (v) IBGE sem estimativa de população para 2023 (interpolada).

## 3. Principais problemas de qualidade e decisões
Priorizados na EDA (`notebooks/projeto_cnpj.ipynb`, Seção 2.6). Base final: **39,347,584 linhas** (0 removidas do bronze). Integração: **99.90%** dos estabelecimentos (fora o exterior) ligados a município IBGE e **100.00%** a Empresas.

| Problema | Decisão | Justificativa | Linhas afetadas |
|---|---|---|---|
| Colunas com tipos inadequados (tudo texto: datas AAAAMMDD, códigos, capital com vírgula) | Converter datas para DATE, capital_social para DOUBLE, divisão CNAE para SMALLINT; nomes em snake_case sem acentos | Tipos corretos reduzem memória e permitem operações de data/numéricas | 39.347.584 |
| Data de situação cadastral ausente ou zerada ('00000000') | Converter para NULL | Zero não é data; manter quebraria cálculos de intervalo | 0 |
| Data de início inválida/impossível (não converte para data) | Remover o registro | Sem data de início não há análise temporal; volume desprezível | 0 |
| Códigos fora do domínio (situação cadastral / matriz-filial) | Remover o registro | Código não existe no dicionário; não pode ser decodificado | 0 |
| Duplicados pela chave CNPJ completo (básico+ordem+DV) | Manter 1 registro (mais recente por data de situação) | O CNPJ de 14 dígitos identifica unicamente um estabelecimento | 0 |
| Data de situação anterior ao início da atividade | Manter e marcar (flag_data_inconsistente); dias_ate_baixa fica nulo | Pode ser erro de cadastro ou retroatividade legal; remover viesaria a série de baixas | 484 |
| Estabelecimentos no exterior (UF = 'EX') | Manter com flag_exterior; excluir de análises por UF/mapa | Não têm município IBGE nem população de referência para taxas | 49.140 |
| Campos de contato/endereço detalhado (telefone, e-mail, logradouro, CEP) e razão social | Descartar colunas; manter apenas indicadores tem_email / tem_nome_fantasia | Dados pessoais (LGPD), alta cardinalidade e mojibake de codificação; sem uso nas perguntas | 0 |
| Nome fantasia ausente (string vazia) | Substituir por indicador booleano tem_nome_fantasia | Ausência é informativa (informalidade do nome comercial), não erro | 27.191.167 |
| CNAE principal ausente/zerado | Manter com seção nula; investigar na EDA | Evita descartar registros válidos por atributo secundário | 0 |
| Município RFB (código próprio) sem correspondência com IBGE pela chave (UF, nome normalizado) | Manter com cod_municipio_ibge nulo; excluir de mapas/taxas municipais | Códigos RFB diferem do IBGE; casamento por nome pode falhar em grafias divergentes | 40.789 |
| Estabelecimentos sem registro na tabela Empresas (cnpj_basico sem correspondência) | Manter com flag_sem_empresa; capital/porte/natureza ficam nulos | Descartar perderia aberturas reais; a integração é verificada e reportada | 0 |
| Capital social extremo (> R$ 1.000.000.000) | Marcar com flag_capital_outlier (valor mantido) | Podem ser grandes empresas reais ou erro de digitação; análises de capital usam a mediana/exclusão do flag | 54.382 |
| Porte da empresa sem correspondência | Manter nulo | Apenas dependente da integração com Empresas | 1.225 |
| Seção CNAE não derivável (divisão fora das faixas CNAE 2.0) | Manter nulo | Evita inventar classificação | 0 |

## 4. Resultados
**P1 — Tendência e sazonalidade.** O recorte soma 39,347,584 aberturas. O ano mais forte foi **2025** (5,195,568) e o mais fraco **2015** (2,128,232); o pico mensal bruto foi 2020-09 (884,357), mas **62% dessas aberturas são candidatos a cargo eletivo** (CNPJs criados em ano de eleição); sem eles, o máximo foi 2025-01 (584,715). O índice sazonal médio é máximo em **ago** (1.39) e mínimo em **dez** (0.70).

![Série mensal](figuras/v01_serie_mensal.png)
![Sazonalidade](figuras/v02_sazonalidade.png)

**P2 — Geografia.** Em 2025, as maiores taxas por 100 mil habitantes foram SC (3,686), DF (3,350), SP (3,328); as menores, AP (1,155), AC (1,107), MA (936). A maior variação da taxa 2015→2025 foi em **AM** (+194%). Usar taxas (e não contagens) evita que SP domine o mapa só por tamanho.

![Taxa por UF](figuras/v03_uf_taxa.png)
![Mapa](figuras/v04_mapa_uf.png)

**P3 — Setores.** As três seções CNAE com mais aberturas são Comércio e reparação de veículos (24.9%); Outros serviços (12.1%); Transporte e armazenagem (9.3%).

![Setores](figuras/v05_setores.png)

**P4 — Sobrevivência.** A proporção já baixada cai dos anos antigos para os recentes: 2015: 47%, 2020: 49%, 2025: 23%. Mediana de dias até a baixa por porte: Empresa de pequeno porte = 764, Microempresa = 535, Demais = 148. *Atenção:* coortes recentes têm menos tempo de exposição, o que baixa mecanicamente a proporção.

![Sobrevivência](figuras/v08_sobrevivencia.png)
![Duração por porte](figuras/v06_duracao_porte.png)

**P5 — Perfil.** Porte: Microempresa 86.8%, Demais 9.7%, Empresa de pequeno porte 3.4%. Naturezas mais comuns: Empresário (Individual); Sociedade Empresária Limitada; Candidato a Cargo Político Eletivo. 38,199,569 matrizes e 1,148,015 filiais. Mediana do capital social (sem outliers): R$ 4,000.

![Porte e tipo](figuras/v09_porte_tipo.png)
![Relação população-aberturas](figuras/v07_populacao_aberturas.png)
![Correlação](figuras/v10_correlacao_silver.png)

**Efeito da limpeza.**

![Antes e depois](figuras/v11_antes_depois.png)

## 5. Limitações
- **Viés de estoque:** a base é uma fotografia de 2026-10; estabelecimentos baixados há muitos anos podem ter sido removidos da fonte, subestimando aberturas dos primeiros anos que não sobreviveram.
- **Casamento de município por nome** (a RFB não usa código IBGE): grafias divergentes deixam parte dos municípios sem correspondência (ver log).
- **População 2023** interpolada; população por município de 2015–2021 vem de estimativas revisadas pelo IBGE.
- **Aberturas ≠ empresas:** conta estabelecimentos (matrizes e filiais); MEI e empresas informais têm tratamento específico não explorado aqui.
- Campos de endereço e contato foram descartados por privacidade, o que impede análises de microlocalização.

## 6. Próximos passos (Parte 2)
Modelar a **probabilidade de baixa** (sobrevivência/Kaplan-Meier e regressão de Cox) por setor, porte e município; prever aberturas mensais por UF com séries temporais; usar o CNAE secundário e a tabela de Sócios/Simples para enriquecer o perfil; escalar o pipeline para todos os anos da base.
