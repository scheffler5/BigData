# Dicionário de dados

Fonte: Receita Federal do Brasil — Cadastro Nacional da Pessoa Jurídica (dados abertos). Layout oficial dos arquivos sem cabeçalho; a ordem abaixo é a ordem das colunas no CSV.

## 1. Estabelecimentos (bronze: `data/bronze/estabelecimentos/`)

Todos os campos são lidos como texto (`VARCHAR`) na camada bronze; o tipo esperado indica o tratamento na silver.

| # | Variável | Tipo esperado | Descrição | Domínio |
|---|---|---|---|---|
| 1 | `cnpj_basico` | texto(8) | 8 primeiros dígitos do CNPJ (identifica a empresa) | numérico com zeros à esquerda |
| 2 | `cnpj_ordem` | texto(4) | Número do estabelecimento (0001 = matriz) | `0001`–`9999` |
| 3 | `cnpj_dv` | texto(2) | Dígitos verificadores | `00`–`99` |
| 4 | `identificador_matriz_filial` | categórica | Tipo do estabelecimento | `1` Matriz, `2` Filial |
| 5 | `nome_fantasia` | texto | Nome fantasia | livre; vazio = ausente |
| 6 | `situacao_cadastral` | categórica | Situação do CNPJ | `01` Nula, `02` Ativa, `03` Suspensa, `04` Inapta, `08` Baixada |
| 7 | `data_situacao_cadastral` | data | Data da situação atual | `AAAAMMDD`; `00000000`/vazio = não informada |
| 8 | `motivo_situacao_cadastral` | categórica | Motivo da situação | códigos da tabela `Motivos` (63 valores) |
| 9 | `nome_cidade_exterior` | texto | Cidade (estab. no exterior) | livre |
| 10 | `pais` | categórica | País (estab. no exterior) | tabela `Paises` |
| 11 | `data_inicio_atividade` | data | Início da atividade | `AAAAMMDD` |
| 12 | `cnae_fiscal_principal` | categórica(7) | CNAE principal | tabela `Cnaes` (CNAE 2.x, ≈ 1.360 códigos) |
| 13 | `cnae_fiscal_secundaria` | texto | CNAEs secundários separados por vírgula | lista de códigos |
| 14–17 | `tipo_logradouro`, `logradouro`, `numero`, `complemento` | texto | Endereço | livre |
| 18 | `bairro` | texto | Bairro | livre |
| 19 | `cep` | texto(8) | CEP | 8 dígitos |
| 20 | `uf` | categórica | Unidade da Federação | 27 UFs; `EX` = exterior |
| 21 | `municipio` | categórica(4) | **Código de município da RFB** (≠ código IBGE) | tabela `Municipios` (5.572 valores) |
| 22–27 | `ddd1`, `telefone1`, `ddd2`, `telefone2`, `ddd_fax`, `fax` | texto | Contatos | livre |
| 28 | `correio_eletronico` | texto | E-mail | livre |
| 29 | `situacao_especial` | texto | Situação especial | livre |
| 30 | `data_situacao_especial` | data | Data da situação especial | `AAAAMMDD` |
| — | `ano_inicio` *(derivada)* | inteiro | Ano de `data_inicio_atividade` — partição Parquet | 2015–2025 |

## 2. Empresas (bronze: `data/bronze/empresas/`)

| # | Variável | Tipo esperado | Descrição | Domínio |
|---|---|---|---|---|
| 1 | `cnpj_basico` | texto(8) | Chave de junção com Estabelecimentos | — |
| 2 | `razao_social` | texto | Razão social | livre (descartada na silver) |
| 3 | `natureza_juridica` | categórica(4) | Natureza jurídica | tabela `Naturezas` (92 valores) |
| 4 | `qualificacao_responsavel` | categórica | Qualificação do responsável | tabela `Qualificacoes` |
| 5 | `capital_social` | decimal | Capital social em R$ (vírgula decimal) | ≥ 0 |
| 6 | `porte` | categórica | Porte da empresa | `00` Não informado, `01` Microempresa, `03` Pequeno porte, `05` Demais |
| 7 | `ente_federativo_responsavel` | texto | Para órgãos públicos | livre |

## 3. Tabelas de domínio (`data/bronze/dominios/`)
`cnaes`, `motivos`, `municipios`, `naturezas`, `paises`, `qualificacoes` — todas com 2 colunas: `codigo`, `descricao`.

## 4. IBGE (`data/bronze/ibge/`)

| Arquivo | Variáveis | Descrição |
|---|---|---|
| `municipios.parquet` | `cod_municipio` (7 dígitos IBGE), `nome_municipio`, `cod_uf`, `uf`, `nome_uf`, `regiao_sigla`, `regiao` | Malha municipal (API Localidades) — 5.571 municípios |
| `populacao.parquet` | `cod_municipio`, `ano`, `populacao`, `fonte_populacao` | Estimativas (SIDRA 6579) e Censo 2022 (SIDRA 4709); **2023 interpolado linearmente** (IBGE não publicou) |
| `malha_uf.geojson` | polígonos das UFs (`codarea` = código da UF) | API Malhas v3 |

## 5. Base tratada — silver (`data/silver/estabelecimentos/`, particionada por `ano_inicio`/`uf`)

| Variável | Tipo | Descrição | Domínio |
|---|---|---|---|
| `cnpj` | texto(14) | CNPJ completo (chave única) | 14 dígitos |
| `cnpj_basico` | texto(8) | Raiz do CNPJ | — |
| `tipo_estabelecimento` | categórica | Matriz ou filial | `Matriz`, `Filial` |
| `cod_situacao_cadastral` / `situacao_cadastral` | categórica | Código e rótulo da situação | Nula, Ativa, Suspensa, Inapta, Baixada |
| `data_situacao_cadastral` | data | Data da situação (nulo se não informada) | ≥ 1900 |
| `cod_motivo_situacao` / `motivo_situacao` | categórica | Motivo da situação | tabela Motivos |
| `data_inicio_atividade` | data | Início da atividade | 2015-01-01 a 2025-12-31 |
| `ano_inicio`, `mes_inicio`, `ano_mes_inicio` | inteiro / inteiro / texto | Derivadas da data de início | 2015–2025; 1–12; `AAAA-MM` |
| `cnae_principal`, `cnae_descricao` | categórica | CNAE principal e descrição | tabela Cnaes |
| `cnae_divisao` | inteiro (SMALLINT) | 2 primeiros dígitos do CNAE | 1–99 |
| `cnae_secao`, `cnae_secao_nome` | categórica | Seção CNAE 2.0 (A–U) | 21 seções |
| `uf` | categórica | UF | 27 UFs + `EX` |
| `regiao` | categórica | Região geográfica (IBGE) | Norte, Nordeste, Sudeste, Sul, Centro-Oeste, Exterior |
| `cod_municipio_ibge`, `municipio` | inteiro/texto | Município IBGE (nulo se não casou) | 7 dígitos |
| `tem_nome_fantasia`, `tem_email` | booleana | Indicadores (substituem os campos originais) | V/F |
| `natureza_juridica`, `cod_natureza_juridica` | categórica | Natureza jurídica (da Empresas) | tabela Naturezas |
| `porte_empresa` | categórica | Porte da empresa | Não informado, Microempresa, Pequeno porte, Demais |
| `capital_social` | double | Capital social em R$ | ≥ 0 |
| `dias_ate_baixa` | inteiro | Dias entre início e baixa (só baixadas) | ≥ 0 |
| `flag_exterior` | booleana | Estabelecimento no exterior (`uf = EX`) | V/F |
| `flag_data_inconsistente` | booleana | Data de situação anterior ao início | V/F |
| `flag_baixada_com_data` | booleana | Baixada com data válida | V/F |
| `flag_capital_outlier` | booleana | Capital social > R$ 1 bilhão | V/F |
| `flag_sem_empresa` | booleana | Sem correspondência na tabela Empresas | V/F |

## 6. Gold (`data/gold/`)
- `aberturas_uf_ano.parquet`: `uf`, `ano`, `aberturas`, `populacao`, `aberturas_por_100mil`
- `aberturas_municipio_ano.parquet`: idem por município IBGE
- `aberturas_mensal.parquet`: `ano_mes_inicio`, `ano`, `mes`, `aberturas`, `matrizes`
