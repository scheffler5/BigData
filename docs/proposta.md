# Ficha de proposta — Semana 1

**Tema:** Empresas brasileiras (CNPJ) — dinâmica de abertura de estabelecimentos
**Disciplina:** Big Data — Projeto final, Etapa 1

## Fonte
| Item | Detalhe |
|---|---|
| Portal | https://dados.gov.br — conjunto *Cadastro Nacional da Pessoa Jurídica – CNPJ* |
| Órgão | Receita Federal do Brasil (RFB) |
| Arquivos | `Estabelecimentos0–9.zip`, `Empresas0–9.zip` e tabelas de domínio (`Cnaes`, `Motivos`, `Municipios`, `Naturezas`, `Paises`, `Qualificacoes`) — compartilhamento público da RFB (`arquivos.receitafederal.gov.br`), uma pasta `AAAA-MM` por competência mensal |
| Formato de origem | ZIP → CSV sem cabeçalho, separador `;`, aspas `"`, codificação ISO-8859-1 (latin-1), datas `AAAAMMDD`, decimal com vírgula |
| Licença | Dados abertos (Decreto nº 8.777/2016); o portal dados.gov.br indica ODbL / uso livre com citação da fonte |
| Documentação | Metadados do CNPJ (layout dos arquivos) publicados pela RFB junto aos dados e no dados.gov.br — transcritos em `docs/dicionario_dados.md` |
| Competência usada | 2026-10 (fotografia do cadastro em outubro/2026) |

## Recorte
- **Unidade de análise:** estabelecimento (CNPJ de 14 dígitos), com dados da empresa (CNPJ básico) agregados.
- **Período:** estabelecimentos com **início de atividade entre 2015 e 2025** (11 anos completos → série temporal).
- **Geografia:** todas as UFs (+ marcação de estabelecimentos no exterior).
- **Fontes secundárias (integração):** IBGE — API de Localidades (municípios/UF/região), SIDRA 6579 e 4709 (população 2015–2025, taxas por 100 mil hab.) e API de Malhas (mapa por UF).

## Estimativa de volume
| Camada | Estimativa |
|---|---|
| Estabelecimentos no cadastro (todas as épocas) | ≈ 70 milhões de linhas, 30 colunas, ≈ 3,4 GB em ZIP |
| Recorte 2015–2025 | ≈ 35–45 milhões de linhas (≫ 5 milhões exigidos) |
| Empresas | ≈ 60 milhões de linhas (7 colunas) |
| Parquet (zstd) | ≈ 10% do tamanho do CSV |

Atende aos requisitos mínimos: ≥ 5 M de linhas, ≥ 36 meses de cobertura (132 meses) e integração com uma segunda fonte (IBGE).

## Cinco perguntas de pesquisa
1. **Tendência e sazonalidade:** como evoluiu o número de aberturas de estabelecimentos entre 2015 e 2025 e há sazonalidade mensal (efeito pandemia, janeiro/dezembro)?
2. **Geografia:** quais UFs e regiões têm a maior taxa de abertura **por 100 mil habitantes** e como essa taxa mudou ao longo do período?
3. **Setores:** quais seções da CNAE concentram as aberturas e como mudou a composição setorial (ex.: comércio × serviços profissionais)?
4. **Sobrevivência:** que proporção dos estabelecimentos abertos em cada ano já foi baixada e quanto tempo (dias) duram até a baixa, por porte da empresa?
5. **Perfil das aberturas:** como se distribuem porte, natureza jurídica e capital social das aberturas, e há diferença entre matriz e filial?

## Riscos conhecidos
- Mudança de URL/layout da fonte (a RFB migrou o repositório em 2025) → o script lista a pasta via WebDAV e valida os nomes esperados.
- Base reflete o **estado atual** do cadastro (viés de sobrevivência para análise de "estoque" em anos antigos; baixadas continuam presentes).
- Mistura de codificações no CSV e código de município próprio da RFB (≠ IBGE) → tratados na limpeza.
