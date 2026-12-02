"""Limpeza e tratamento: bronze -> silver (Parquet particionado) + tabelas gold + log de limpeza.

Uso:  python src/limpeza.py

Cada problema encontrado na EDA recebe uma decisão justificada e o efeito é medido
(linhas afetadas / linhas antes e depois). O log fica em data/silver/log_limpeza.csv.
"""
from __future__ import annotations

import shutil
import sys
import time
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as cfg  # noqa: E402

B_ESTAB = f"read_parquet('{cfg.BRONZE}/estabelecimentos/**/*.parquet', hive_partitioning=true)"
B_EMP = f"read_parquet('{cfg.BRONZE}/empresas/*.parquet')"
B_DOM = lambda n: f"read_parquet('{cfg.BRONZE}/dominios/{n}.parquet')"  # noqa: E731
B_IBGE_MUN = f"read_parquet('{cfg.BRONZE}/ibge/municipios.parquet')"
B_IBGE_POP = f"read_parquet('{cfg.BRONZE}/ibge/populacao.parquet')"
SILVER_ESTAB = cfg.SILVER / "estabelecimentos"

# Seções CNAE 2.0 (IBGE) a partir da divisão (2 primeiros dígitos do CNAE)
SECOES = [
    ("A", "Agricultura, pecuária e pesca", 1, 3), ("B", "Indústrias extrativas", 5, 9),
    ("C", "Indústrias de transformação", 10, 33), ("D", "Eletricidade e gás", 35, 35),
    ("E", "Água, esgoto e resíduos", 36, 39), ("F", "Construção", 41, 43),
    ("G", "Comércio e reparação de veículos", 45, 47), ("H", "Transporte e armazenagem", 49, 53),
    ("I", "Alojamento e alimentação", 55, 56), ("J", "Informação e comunicação", 58, 63),
    ("K", "Financeiras e seguros", 64, 66), ("L", "Atividades imobiliárias", 68, 68),
    ("M", "Profissionais, científicas e técnicas", 69, 75), ("N", "Administrativas e complementares", 77, 82),
    ("O", "Administração pública", 84, 84), ("P", "Educação", 85, 85),
    ("Q", "Saúde humana e serviços sociais", 86, 88), ("R", "Artes, cultura e esporte", 90, 93),
    ("S", "Outros serviços", 94, 96), ("T", "Serviços domésticos", 97, 97), ("U", "Organismos internacionais", 99, 99),
]
SITUACAO = {"01": "Nula", "02": "Ativa", "03": "Suspensa", "04": "Inapta", "08": "Baixada"}
PORTE = {"00": "Não informado", "01": "Microempresa", "03": "Empresa de pequeno porte", "05": "Demais"}
CAPITAL_OUTLIER = 1_000_000_000   # R$ 1 bilhão: regra explícita de marcação (não remove)


def main() -> None:
    t0 = time.perf_counter()
    shutil.rmtree(SILVER_ESTAB, ignore_errors=True)
    cfg.SILVER.mkdir(parents=True, exist_ok=True)
    cfg.GOLD.mkdir(parents=True, exist_ok=True)
    tmp = cfg.BRONZE / "_tmp"; tmp.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(tmp / 'limpeza.duckdb'))   # em arquivo: tabelas grandes derramam p/ disco, não p/ swap
    con.execute(f"PRAGMA temp_directory='{tmp}'")
    con.execute("PRAGMA threads=3"); con.execute("PRAGMA memory_limit='5GB'")
    con.execute("SET preserve_insertion_order=false")
    log: list[dict] = []

    def reg(problema, decisao, justificativa, afetadas, antes=None, depois=None):
        log.append({"problema": problema, "decisao": decisao, "justificativa": justificativa,
                    "linhas_afetadas": int(afetadas), "linhas_antes": antes, "linhas_depois": depois})
        print(f"  - {problema}: {int(afetadas):,} linhas")

    # --------------------------------------------------------------- diagnóstico (contagens na bronze)
    print("Diagnóstico na camada bronze ...")
    ANOS = range(cfg.ANO_INICIO_MIN, cfg.ANO_INICIO_MAX + 1)
    acum = [0] * 11; chaves = 0
    for y in ANOS:                       # por ano: a chave CNPJ nunca cruza anos, então a soma é exata
        r = con.execute(f"""
            SELECT count(*), count(*) FILTER (WHERE data_situacao_cadastral IS NULL OR data_situacao_cadastral IN ('0','00000000','')),
              count(*) FILTER (WHERE data_inicio_atividade IN ('0','00000000','') OR TRY_STRPTIME(data_inicio_atividade,'%Y%m%d') IS NULL),
              count(*) FILTER (WHERE uf = 'EX'),
              count(*) FILTER (WHERE data_situacao_cadastral < data_inicio_atividade AND data_situacao_cadastral NOT IN ('0','00000000','')),
              count(*) FILTER (WHERE data_inicio_atividade > '{cfg.COMPETENCIA.replace('-', '')}31'),
              count(*) FILTER (WHERE situacao_cadastral NOT IN ('01','02','03','04','08')),
              count(*) FILTER (WHERE identificador_matriz_filial NOT IN ('1','2')),
              count(*) FILTER (WHERE cnae_fiscal_principal IS NULL OR cnae_fiscal_principal IN ('','0','0000000')),
              count(*) FILTER (WHERE nome_fantasia IS NULL OR nome_fantasia = ''),
              count(*) FILTER (WHERE municipio = '' OR municipio IS NULL)
            FROM {B_ESTAB} WHERE ano_inicio = {y}""").fetchone()
        acum = [a_ + b_ for a_, b_ in zip(acum, r)]
        chaves += con.execute(f"SELECT count(*) FROM (SELECT 1 FROM {B_ESTAB} WHERE ano_inicio = {y} GROUP BY cnpj_basico, cnpj_ordem, cnpj_dv)").fetchone()[0]
        print(f"  {y}: {r[0]:,}")
    (n0, dt_sit_zero, dt_ini_inv, exterior, dt_incons, dt_futura, sit_inv, mf_inv,
     cnae_ausente, nf_vazio, mun_ausente) = acum
    dup = n0 - chaves

    # --------------------------------------------------------------- tabelas auxiliares
    con.execute("CREATE TABLE secao_cnae AS SELECT * FROM (VALUES " + ",".join(
        f"('{s}','{nome}',{a},{b})" for s, nome, a, b in SECOES) + ") t(secao, secao_nome, div_ini, div_fim)")
    con.execute("CREATE TABLE sit_map AS SELECT * FROM (VALUES " + ",".join(
        f"('{k}','{v}')" for k, v in SITUACAO.items()) + ") t(cod, rotulo)")
    con.execute("CREATE TABLE porte_map AS SELECT * FROM (VALUES " + ",".join(
        f"('{k}','{v}')" for k, v in PORTE.items()) + ") t(cod, rotulo)")
    norm = "regexp_replace(upper(strip_accents({c})), '[^A-Z0-9]', '', 'g')"
    # município RFB -> IBGE: chave (UF, nome normalizado)
    con.execute(f"""CREATE TABLE mun_rfb_ibge AS
        SELECT r.codigo AS cod_municipio_rfb, i.cod_municipio AS cod_municipio_ibge, i.uf, i.nome_municipio,
               i.regiao, i.regiao_sigla
        FROM {B_DOM('municipios')} r
        JOIN {B_IBGE_MUN} i ON {norm.format(c='r.descricao')} = {norm.format(c='i.nome_municipio')}""")
    # (um mesmo nome pode existir em UFs diferentes; a chave final inclui a UF do estabelecimento)
    con.execute(f"""CREATE TABLE mun_ibge AS
        SELECT i.cod_municipio AS cod_municipio_ibge, i.uf, i.nome_municipio, i.regiao, i.regiao_sigla,
               {norm.format(c='i.nome_municipio')} AS chave
        FROM {B_IBGE_MUN} i""")
    con.execute(f"""CREATE TABLE mun_rfb AS
        SELECT codigo AS cod_municipio_rfb, descricao AS municipio_rfb, {norm.format(c='descricao')} AS chave
        FROM {B_DOM('municipios')}""")

    # Empresas enxuta e sem repetição de cnpj_basico (a fonte repete 1 chave): 1 linha, prefere natureza informada
    con.execute(f'''CREATE TABLE emp AS
        SELECT cnpj_basico, arg_min(natureza_juridica, (natureza_juridica = '0000')::INT) AS natureza_juridica,
               max(capital_social) AS capital_social, any_value(porte) AS porte
        FROM {B_EMP} GROUP BY cnpj_basico''')

    # --------------------------------------------------------------- transformação principal
    print("Transformando bronze -> silver ...")
    sql_base = lambda y: f"""
    WITH base AS (
        SELECT e.cnpj_basico, e.cnpj_ordem, e.cnpj_dv, e.identificador_matriz_filial, e.situacao_cadastral,
               e.motivo_situacao_cadastral, e.cnae_fiscal_principal, e.uf, e.municipio, e.nome_fantasia,
               e.correio_eletronico, e.data_inicio_atividade,
               CAST(e.ano_inicio AS INTEGER) AS ano,
               TRY_STRPTIME(e.data_inicio_atividade, '%Y%m%d')::DATE AS dt_inicio,
               CASE WHEN e.data_situacao_cadastral IN ('0','00000000','') THEN NULL
                    ELSE TRY_STRPTIME(e.data_situacao_cadastral, '%Y%m%d')::DATE END AS dt_situacao
        FROM {B_ESTAB} e
        WHERE e.ano_inicio = {y} AND e.situacao_cadastral IN ('01','02','03','04','08')   -- códigos válidos do domínio
          AND e.identificador_matriz_filial IN ('1','2')
    ),
    dedup AS (
        SELECT * FROM base
        WHERE dt_inicio IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY cnpj_basico, cnpj_ordem, cnpj_dv
                                   ORDER BY dt_situacao DESC NULLS LAST) = 1
    )
    SELECT
        d.cnpj_basico || d.cnpj_ordem || d.cnpj_dv                          AS cnpj,
        d.cnpj_basico,
        CASE d.identificador_matriz_filial WHEN '1' THEN 'Matriz' ELSE 'Filial' END AS tipo_estabelecimento,
        d.situacao_cadastral                                                AS cod_situacao_cadastral,
        s.rotulo                                                            AS situacao_cadastral,
        d.dt_situacao                                                       AS data_situacao_cadastral,
        d.motivo_situacao_cadastral                                         AS cod_motivo_situacao,
        mo.descricao                                                        AS motivo_situacao,
        d.dt_inicio                                                         AS data_inicio_atividade,
        d.ano                                                               AS ano_inicio,
        month(d.dt_inicio)                                                  AS mes_inicio,
        strftime(d.dt_inicio, '%Y-%m')                                      AS ano_mes_inicio,
        d.cnae_fiscal_principal                                             AS cnae_principal,
        cn.descricao                                                        AS cnae_descricao,
        CAST(NULLIF(substr(d.cnae_fiscal_principal, 1, 2), '') AS SMALLINT) AS cnae_divisao,
        sc.secao                                                            AS cnae_secao,
        sc.secao_nome                                                       AS cnae_secao_nome,
        d.uf,
        COALESCE(mi.regiao, CASE WHEN d.uf = 'EX' THEN 'Exterior' END)      AS regiao,
        mi.cod_municipio_ibge,
        COALESCE(mi.nome_municipio, mr.municipio_rfb)                       AS municipio,
        (COALESCE(d.nome_fantasia, '') <> '')                                          AS tem_nome_fantasia,
        (COALESCE(d.correio_eletronico, '') <> '')                                     AS tem_email,
        (d.uf = 'EX')                                                       AS flag_exterior,
        (d.dt_situacao IS NOT NULL AND d.dt_situacao < d.dt_inicio)         AS flag_data_inconsistente,
        (d.dt_situacao IS NOT NULL AND d.dt_situacao >= d.dt_inicio
             AND d.situacao_cadastral = '08')                               AS flag_baixada_com_data,
        CASE WHEN d.situacao_cadastral = '08' AND d.dt_situacao >= d.dt_inicio
             THEN date_diff('day', d.dt_inicio, d.dt_situacao) END          AS dias_ate_baixa,
        n.descricao                                                         AS natureza_juridica,
        em.natureza_juridica                                                AS cod_natureza_juridica,
        pm.rotulo                                                           AS porte_empresa,
        TRY_CAST(replace(em.capital_social, ',', '.') AS DOUBLE)            AS capital_social,
        (TRY_CAST(replace(em.capital_social, ',', '.') AS DOUBLE) > {CAPITAL_OUTLIER}) AS flag_capital_outlier,
        (em.cnpj_basico IS NULL)                                            AS flag_sem_empresa
    FROM dedup d
    LEFT JOIN sit_map s  ON s.cod = d.situacao_cadastral
    LEFT JOIN {B_DOM('motivos')} mo ON mo.codigo = d.motivo_situacao_cadastral
    LEFT JOIN {B_DOM('cnaes')}   cn ON cn.codigo = d.cnae_fiscal_principal
    LEFT JOIN secao_cnae sc ON CAST(NULLIF(substr(d.cnae_fiscal_principal, 1, 2), '') AS SMALLINT) BETWEEN sc.div_ini AND sc.div_fim
    LEFT JOIN mun_rfb mr ON mr.cod_municipio_rfb = d.municipio
    LEFT JOIN mun_ibge mi ON mi.uf = d.uf AND mi.chave = mr.chave
    LEFT JOIN emp em ON em.cnpj_basico = d.cnpj_basico
    LEFT JOIN {B_DOM('naturezas')} n ON n.codigo = em.natureza_juridica
    LEFT JOIN porte_map pm ON pm.cod = em.porte
    """
    for y in ANOS:                       # um ano por vez: memória limitada e previsível
        con.execute(f"""COPY ({sql_base(y)}) TO '{SILVER_ESTAB}' (FORMAT parquet, COMPRESSION zstd,
                        PARTITION_BY (ano_inicio, uf), FILENAME_PATTERN 'a{y}_{{i}}', OVERWRITE_OR_IGNORE true)""")
        print(f"  silver {y} ok")
    S = f"read_parquet('{SILVER_ESTAB}/**/*.parquet', hive_partitioning=true)"
    n1 = con.execute(f"SELECT count(*) FROM {S}").fetchone()[0]

    # --------------------------------------------------------------- medição dos efeitos
    m = con.execute(f"""SELECT
        count(*) FILTER (WHERE flag_sem_empresa),
        count(*) FILTER (WHERE cod_municipio_ibge IS NULL AND NOT flag_exterior),
        count(*) FILTER (WHERE flag_data_inconsistente),
        count(*) FILTER (WHERE flag_capital_outlier),
        count(*) FILTER (WHERE cnae_secao IS NULL),
        count(*) FILTER (WHERE porte_empresa IS NULL)
        FROM {S}""").fetchone()
    sem_emp, sem_mun, incons, cap_out, sem_secao, sem_porte = m

    print("Registrando log de limpeza ...")
    reg("Colunas com tipos inadequados (tudo texto: datas AAAAMMDD, códigos, capital com vírgula)",
        "Converter datas para DATE, capital_social para DOUBLE, divisão CNAE para SMALLINT; nomes em snake_case sem acentos",
        "Tipos corretos reduzem memória e permitem operações de data/numéricas", n0, n0, n0)
    reg("Data de situação cadastral ausente ou zerada ('00000000')", "Converter para NULL",
        "Zero não é data; manter quebraria cálculos de intervalo", dt_sit_zero, n0, n0)
    reg("Data de início inválida/impossível (não converte para data)", "Remover o registro",
        "Sem data de início não há análise temporal; volume desprezível", dt_ini_inv, n0, n0 - dt_ini_inv)
    reg("Códigos fora do domínio (situação cadastral / matriz-filial)", "Remover o registro",
        "Código não existe no dicionário; não pode ser decodificado", sit_inv + mf_inv, n0, None)
    reg("Duplicados pela chave CNPJ completo (básico+ordem+DV)", "Manter 1 registro (mais recente por data de situação)",
        "O CNPJ de 14 dígitos identifica unicamente um estabelecimento", dup, n0, chaves)
    reg("Data de situação anterior ao início da atividade", "Manter e marcar (flag_data_inconsistente); dias_ate_baixa fica nulo",
        "Pode ser erro de cadastro ou retroatividade legal; remover viesaria a série de baixas", incons, None, None)
    reg("Estabelecimentos no exterior (UF = 'EX')", "Manter com flag_exterior; excluir de análises por UF/mapa",
        "Não têm município IBGE nem população de referência para taxas", exterior, None, None)
    reg("Campos de contato/endereço detalhado (telefone, e-mail, logradouro, CEP) e razão social",
        "Descartar colunas; manter apenas indicadores tem_email / tem_nome_fantasia",
        "Dados pessoais (LGPD), alta cardinalidade e mojibake de codificação; sem uso nas perguntas", 0, None, None)
    reg("Nome fantasia ausente (string vazia)", "Substituir por indicador booleano tem_nome_fantasia",
        "Ausência é informativa (informalidade do nome comercial), não erro", nf_vazio, None, None)
    reg("CNAE principal ausente/zerado", "Manter com seção nula; investigar na EDA",
        "Evita descartar registros válidos por atributo secundário", cnae_ausente, None, None)
    reg("Município RFB (código próprio) sem correspondência com IBGE pela chave (UF, nome normalizado)",
        "Manter com cod_municipio_ibge nulo; excluir de mapas/taxas municipais",
        "Códigos RFB diferem do IBGE; casamento por nome pode falhar em grafias divergentes", sem_mun, n1, n1)
    reg("Estabelecimentos sem registro na tabela Empresas (cnpj_basico sem correspondência)",
        "Manter com flag_sem_empresa; capital/porte/natureza ficam nulos",
        "Descartar perderia aberturas reais; a integração é verificada e reportada", sem_emp, n1, n1)
    reg(f"Capital social extremo (> R$ {CAPITAL_OUTLIER:,.0f})".replace(",", "."),
        "Marcar com flag_capital_outlier (valor mantido)",
        "Podem ser grandes empresas reais ou erro de digitação; análises de capital usam a mediana/exclusão do flag",
        cap_out, None, None)
    reg("Porte da empresa sem correspondência", "Manter nulo", "Apenas dependente da integração com Empresas", sem_porte, None, None)
    reg("Seção CNAE não derivável (divisão fora das faixas CNAE 2.0)", "Manter nulo", "Evita inventar classificação", sem_secao, None, None)
    reg("Total tratado", "Gravar silver particionado por ano_inicio/uf", "Base final para a Parte 2", 0, n0, n1)

    pd.DataFrame(log).to_csv(cfg.SILVER / "log_limpeza.csv", index=False)

    # --------------------------------------------------------------- gold (agregados para visualização)
    print("Gerando tabelas gold ...")
    con.execute(f"""COPY (
        SELECT e.uf, e.ano_inicio AS ano, count(*) AS aberturas, any_value(p.populacao_uf) AS populacao,
               count(*) * 100000.0 / any_value(p.populacao_uf) AS aberturas_por_100mil
        FROM {S} e
        JOIN (SELECT m.uf, p.ano, sum(p.populacao) populacao_uf FROM {B_IBGE_POP} p
              JOIN {B_IBGE_MUN} m USING (cod_municipio) GROUP BY 1, 2) p ON p.uf = e.uf AND p.ano = e.ano_inicio
        WHERE NOT e.flag_exterior GROUP BY e.uf, e.ano_inicio ORDER BY 1, 2
    ) TO '{cfg.GOLD}/aberturas_uf_ano.parquet' (FORMAT parquet)""")
    con.execute(f"""COPY (
        SELECT e.cod_municipio_ibge, any_value(e.municipio) municipio, any_value(e.uf) uf, e.ano_inicio AS ano,
               count(*) AS aberturas, any_value(p.populacao) AS populacao,
               count(*) * 100000.0 / any_value(p.populacao) AS aberturas_por_100mil
        FROM {S} e JOIN {B_IBGE_POP} p ON p.cod_municipio = e.cod_municipio_ibge AND p.ano = e.ano_inicio
        WHERE e.cod_municipio_ibge IS NOT NULL GROUP BY e.cod_municipio_ibge, e.ano_inicio
    ) TO '{cfg.GOLD}/aberturas_municipio_ano.parquet' (FORMAT parquet)""")
    con.execute(f"""COPY (
        SELECT ano_mes_inicio, ano_inicio AS ano, mes_inicio AS mes, count(*) AS aberturas,
               count(*) FILTER (WHERE tipo_estabelecimento = 'Matriz') AS matrizes
        FROM {S} GROUP BY 1, 2, 3 ORDER BY 1
    ) TO '{cfg.GOLD}/aberturas_mensal.parquet' (FORMAT parquet)""")
    shutil.rmtree(tmp, ignore_errors=True)
    print(f"\nSilver: {n1:,} linhas (bronze: {n0:,}). Tempo: {time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
