# Análise do processamento com Spark (Parte 2) — resultados medidos

Ambiente: 1 nó (Docker sobre WSL2 no servidor Windows 11, Ryzen 7 8845HS, SSD SATA), HDFS 3.4.1 (replicação 1, 1 DataNode), Spark 3.5.6 no YARN,
YARN com 4,2 GB, executores de 2 × (1,25 GB, 2 núcleos). Cada configuração: 5 execuções; **mediana e desvio-padrão das 4 últimas**, a 1ª é a execução "fria".
Dados brutos: `benchmarks/resultados.csv` (110 linhas). Planos de execução: `benchmarks/spark_export/planos_*.json`.

## 1. Volume e camadas (HDFS)
| Camada | Linhas | Tamanho no HDFS | Arquivos | Blocos | Observação |
|---|---|---|---|---|---|
| Bronze — ZIPs originais | 26 arquivos | 6,80 GB | 26 | 64 | intactos, `competencia=2026-10` |
| Bronze — Estabelecimentos (Parquet, por `ano_inicio`) | 73.809.379 | 3,68 GB | 1.049 | 1.049 | = Parte 1 (todas as épocas) |
| Bronze — Empresas (Parquet) | 70.517.438 | 1,16 GB | 11 | 13 | = Parte 1 |
| Silver — Estabelecimentos (`ano_inicio`/`uf`) | 73.809.379 | 1,63 GB | 2.345 | 2.345 | 2.345 partições |
| Gold (5 dimensões, fato, 5 agregados) | 73.809.379 (fato) | 1,22 GB | 1.790 | 1.778 | |

`hdfs fsck`: **HEALTHY** em todas as camadas, 0 blocos corrompidos ou sub-replicados (`reports/fsck_hdfs.txt`). Com 1 DataNode e replicação 1, **não há redundância real**: o teste de distribuição/replicação de blocos fica limitado.
**Redução Parquet × CSV:** os CSVs dos Estabelecimentos somam 17,2 GB; a Bronze em Parquet (todas as épocas) tem 3,68 GB (**−79%**).

## 2. Conferência da Silver com a Parte 1
Silver em PySpark (todas as regras do log da Parte 1) ⇒ **2015–2025: 39.347.584 linhas, idêntico à Parte 1**; comparação por (ano, UF), exterior, sem município IBGE, capital outlier, data inconsistente, sem porte e baixadas: **0 diferenças**. A soma do capital sem outliers difere só na 14ª casa (ponto flutuante).
Uma discrepância inicial (33 estabelecimentos de SP sem porte) vinha de **uma chave repetida em `Empresas`** (`08314885`: uma linha sem porte e outra com porte `05`); a Parte 1 escolheu a linha com porte por acaso (`any_value`), o Spark agora prefere a linha com porte informado (regra determinística).

## 3. Experimentos
| Experimento | Configuração | Mediana (s) | Desvio (s) | Tarefas | Shuffle (MB) |
|---|---|---|---|---|---|
| Schema (Empresas9, 4,5 M linhas) | explícito (`StructType`) × inferido | 5,28 × 5,34 (1 execução) | — | — | — |
| CSV × Parquet (1 arquivo, `groupBy uf`) | CSV (multiLine) | 5,56 | 0,24 | 6 | 0 |
| | Parquet | **1,95** (2,9× mais rápido) | 0,12 | 195 | 0,1 |
| Join com municípios (Silver 2025) | broadcast | **1,27** | 0,30 | 146 | 0 |
| | sort-merge | 1,75 | 0,09 | 165 | 14 |
| Poda de partições (ano 2025) | filtro na coluna de partição | **0,42** (10,6×) | 0,13 | 15 | 0 |
| | filtro em coluna comum | 4,46 | 0,21 | 258 | 0 |
| Escala (agregação com `countDistinct`) | 1 executor (1 núcleo) | 18,33 | 0,35 | 390 | 4,4 |
| | 2 executores | 10,07 (speedup 1,82×; eficiência 91%) | 0,78 | 390 | 4,4 |
| | 3 executores | 8,21 (speedup 2,23×; eficiência 74%) | 0,83 | 390 | 4,4 |

**Leitura dos resultados**
- **Schema explícito × inferência:** não houve diferença de tempo no arquivo pequeno. O ganho é de **correção**: a inferência leu `cnpj_basico` como inteiro (perdendo os zeros à esquerda) e deixou as colunas sem nome (`_c0`…).
- **CSV × Parquet:** o CSV precisa de `multiLine` (há quebras de linha em campos entre aspas), o que o torna **não divisível**: só 6 tarefas, contra 195 do Parquet.
- **Broadcast × sort-merge:** o plano confirma `BroadcastHashJoin` (0 MB de shuffle) × `SortMergeJoin` (14 MB). *Ressalva:* o broadcast rodou primeiro e sua execução fria (4,22 s) inclui aquecimento; a vantagem de 1,4× na mediana vem de 4 execuções.
- **Escala:** o ganho é sub-linear e com só 3 pontos (o limite de memória do YARN impede mais executores). Em máquina única, executores competem pelo mesmo disco e memória.

## 4. Consultas analíticas (10 na Gold, 3 equivalentes na Silver)
Mediana das 4 últimas execuções (s); resultados em `benchmarks/spark_export/saidas/`.
| Consulta | Gold | Silver | | Consulta | Gold |
|---|---|---|---|---|---|
| Q01 aberturas por ano | 1,39 | 0,56 | | Q06 % baixados por coorte | 0,18 |
| Q02 sazonalidade | 1,63 | — | | Q07 mediana de dias até baixa | 4,92 |
| Q03 taxa por UF 2025 | 0,16 | — | | Q08 média móvel 12 m | 0,16 |
| Q04 top municípios | 0,11 | — | | Q09 crescimento por região | 0,15 |
| Q05 setores 2015×2025 | 0,15 | — | | Q10 capital por natureza | 2,11 |

Q06 equivalente na Silver: 0,69 s (**a agregada da Gold é 3,8× mais rápida**); Q07 na Silver: 5,33 s (similar). Em Q01 a **Silver é mais rápida** (0,56 × 1,39 s): a Gold exige um join com `dim_tempo`; o benefício da Gold aparece nas consultas sobre agregados.

## 5. Problemas e limitações encontrados
1. **Muitos arquivos pequenos:** blocos médios de 0,7 MB na Silver e na Gold (128 MB configurados) e 3,5 MB na Bronze, por `partitionBy(ano, uf)` com 2.345 partições. Prejudica leitura e sobrecarrega o NameNode. Mitigação futura: `coalesce`/compactação, ou particionar só por ano.
2. **Disco:** o disco virtual do Docker cresceu a ponto de deixar o C: com 2,9 GB livres; exigiu `fstrim` e compactação do VHDX. O shuffle do join com Empresas (70 M linhas) gravou dezenas de GB temporários; processar **por faixa de anos** resolveu.
3. **Fonte:** chave repetida em `Empresas`; mistura de codificações; CSV com quebras de linha em campos.
4. **Cluster de um nó:** sem redundância de blocos, e o speedup mede concorrência dentro de uma máquina, não distribuição real.
5. Na Gold, **a chave de situação precisa de junção null-safe** (motivo pode ser vazio); a 1ª versão deixou 18.180 linhas sem chave.
