# Modelo dimensional (Gold) — esquema estrela

**Processo de negócio:** abertura e ciclo de vida de estabelecimentos (CNPJ) no Brasil.
**Granularidade da fato:** *um estabelecimento* (CNPJ de 14 dígitos) — uma linha por estabelecimento.
**Dimensões (5):** tempo (com dois papéis: início de atividade e situação cadastral), geografia, CNAE, situação e perfil da empresa.

```mermaid
erDiagram
    FACT_ESTABELECIMENTO }o--|| DIM_TEMPO : "sk_tempo_inicio (papel: início)"
    FACT_ESTABELECIMENTO }o--o| DIM_TEMPO : "sk_tempo_situacao (papel: situação)"
    FACT_ESTABELECIMENTO }o--|| DIM_GEOGRAFIA : sk_geografia
    FACT_ESTABELECIMENTO }o--|| DIM_CNAE : sk_cnae
    FACT_ESTABELECIMENTO }o--|| DIM_SITUACAO : sk_situacao
    FACT_ESTABELECIMENTO }o--|| DIM_PERFIL : sk_perfil
    FACT_POPULACAO_MUNICIPIO_ANO }o--|| DIM_GEOGRAFIA : "cod_municipio = cod_municipio_ibge"

    FACT_ESTABELECIMENTO {
        string cnpj "dimensão degenerada"
        string cnpj_basico
        int sk_tempo_inicio FK
        int sk_tempo_situacao FK
        int sk_geografia FK
        int sk_cnae FK
        int sk_situacao FK
        int sk_perfil FK
        smallint qtd_estabelecimentos "aditiva (=1)"
        double capital_social_empresa "NÃO aditiva"
        int dias_ate_baixa "semi-aditiva (média/mediana)"
        boolean flag_baixada
        int ano_inicio "partição"
    }
    DIM_TEMPO { int sk_tempo PK  date data  int ano  int mes  int trimestre  int semestre  string ano_mes }
    DIM_GEOGRAFIA { int sk_geografia PK  long cod_municipio_ibge  string municipio  string uf  string nome_uf  string regiao }
    DIM_CNAE { int sk_cnae PK  string cnae_principal  string cnae_descricao  int cnae_divisao  string cnae_secao  string cnae_secao_nome }
    DIM_SITUACAO { int sk_situacao PK  string cod_situacao_cadastral  string situacao_cadastral  string cod_motivo_situacao  string motivo_situacao }
    DIM_PERFIL { int sk_perfil PK  string tipo_estabelecimento  string porte_empresa  string cod_natureza_juridica  string natureza_juridica }
    FACT_POPULACAO_MUNICIPIO_ANO { long cod_municipio  int ano  double populacao  string fonte_populacao }
```

## Medidas
| Medida | Tipo | Observação |
|---|---|---|
| `qtd_estabelecimentos` | aditiva | sempre 1; somar em qualquer dimensão |
| `capital_social_empresa` | **não aditiva** | é atributo da *empresa* e se repete em cada estabelecimento dela; somar infla o valor. Usar mediana/média por empresa |
| `dias_ate_baixa` | semi-aditiva | só existe para baixadas; usar média/mediana, nunca soma |
| `populacao` (fato auxiliar) | semi-aditiva | somar entre municípios, não entre anos |

## Chaves substitutas e membros especiais
Chaves `sk_*` geradas por `dense_rank` sobre a chave natural ordenada (estáveis entre execuções com os mesmos dados).
`dim_geografia` inclui membros para **exterior** (`uf = EX`) e **município não identificado** (um por UF), para que a fato nunca fique com chave nula.

## Agregados / visões (≥ 3)
`agg_aberturas_uf_mes`, `agg_aberturas_uf_ano_taxa` (taxa por 100 mil hab.), `agg_aberturas_municipio_ano`, `agg_setor_ano`, `agg_sobrevivencia_coorte`.

## Onde o DW fica
Na **camada Gold** do HDFS (`/datalake/gold`), como tabelas externas registradas no catálogo Spark (banco `gold`). Justificativa: o modelo é recalculado a partir da Silver sem duplicar dados, o Parquet particionado por `ano_inicio` permite poda de partições e a camada de serviço (Supabase/MongoDB) recebe a Gold já pronta.
