# Comparação: Spark SQL × Supabase (PostgreSQL) × MongoDB Atlas

**Mesmo recorte nos três** (394.503 estabelecimentos = 1,0% dos abertos em 2015–2025, escolhidos por hash determinístico do CNPJ; dimensões e agregados completos).
As 10 consultas retornam **resultados idênticos** nas três plataformas (validação automática: `mongodb/pipelines.py --validar`, `supabase/rodar_consultas.py`).

## Tabela de comparação (item 4.3 do PDF)
| Critério | Spark SQL (Gold no HDFS) | Supabase (PostgreSQL) | MongoDB Atlas (M0) |
|---|---|---|---|
| Modelagem | esquema estrela em Parquet (5 dimensões + fato) registrado no catálogo | o mesmo esquema estrela, com PK/FK e índices | **1 coleção desnormalizada** (dimensões embutidas) + coleções de agregados + referências `dim_*` |
| Linguagem | SQL (Spark SQL) | SQL (PostgreSQL) | pipelines de agregação (JSON) |
| Facilidade de escrever as 10 consultas | alta (SQL) | alta (SQL quase idêntico; só casts numéricos) | **baixa a média**: medianas exatas exigiram `$sortArray`/`$reduce`; o M0 limita a 32 MB de memória e não usa disco, o que forçou reescrever Q10 |
| Tamanho ocupado | Gold completa: 1,22 GB no HDFS | 147 MB (`pg_database_size`) de 500 MB | 363 MB lógicos (dados 308 + índices 56); 58 MB em disco (comprimido) |
| Tempo de carga | geração da Gold: ~7 min (73,8 M de linhas; fato em 273 s) | 63 s no total; fato: 44 s (8,923 linhas/s) | 723 s no total; fato: 351 s (1,125 docs/s) |
| Limitações encontradas | arquivos pequenos (blocos de 0,7 MB); um nó, sem redundância | 500 MB e pausa após 7 dias sem uso; latência de ~225 ms (região us-west-2) | 512 MB lógicos; sort/group limitados a 32 MB sem spill em disco; medianas exatas custosas |

## Tempos de consulta (mediana de 4 execuções após a fria, em s) e tempo no servidor
Latência de rede medida: Supabase **225 ms** (`SELECT 1`), Atlas **27 ms** (`ping`). Para comparar só o processamento use as colunas *servidor*.
| Consulta | Spark SQL (recorte) | Supabase total | Supabase servidor (ms) | Atlas total | Atlas servidor (ms) |
|---|---|---|---|---|---|
| Q01 | 0.88 | 0.33 | 153.5 | 0.652 | 824 |
| Q02 | 1.04 | 0.34 | 169.5 | 0.669 | 752 |
| Q03 | 0.16 | 0.23 | 0.2 | 0.029 | 0 |
| Q04 | 0.11 | 0.23 | 0.1 | 0.028 | 0 |
| Q05 | 0.19 | 0.23 | 0.3 | 0.029 | 0 |
| Q06 | 0.20 | 0.23 | 0.1 | 0.028 | 0 |
| Q07 | 0.54 | 0.41 | 220.3 | 0.582 | 611 |
| Q08 | 0.18 | 0.23 | 3.3 | 0.073 | 15 |
| Q09 | 0.16 | 0.23 | 0.4 | 0.028 | 1 |
| Q10 | 0.50 | 0.77 | 659.0 | 0.994 | 1002 |

## Leitura
- **Consultas sobre agregados** (Q03–Q06, Q08, Q09): servidor em ≈ 0 ms nas duas bases; o tempo total é a **latência de rede**. O Atlas parece 8× mais rápido (27 × 225 ms), mas isso é distância até o servidor, não desempenho do banco.
- **Consultas sobre a fato** (Q01, Q02, Q07, Q10): o **PostgreSQL é mais rápido no servidor** (Q01: 153 ms contra 824 ms no MongoDB), apesar dos joins. *Hipótese (não testada):* as dimensões são pequenas e o plano do PostgreSQL as junta com eficiência; os planos `EXPLAIN ANALYZE` estão em `benchmarks/planos_supabase.txt`. Em Q10 o MongoDB precisa agrupar valores distintos antes de calcular a mediana.
- **Spark** no recorte tem sobrecarga fixa por job (≈ 0,1–1 s): não é a ferramenta certa para 394 mil linhas, e só se paga em volumes como a Gold completa (73,8 M).
- Todas as medições vêm de serviços compartilhados (planos gratuitos) e de um único horário do dia; a variação entre execuções pode ser maior que a do servidor dedicado.
