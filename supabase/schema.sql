-- Esquema estrela do DW no Supabase (PostgreSQL), esquema "dw". Dimensões com chave substituta (PK); fato com FKs e índices.
CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_tempo (
  sk_tempo integer PRIMARY KEY, data date NOT NULL, ano smallint NOT NULL, mes smallint NOT NULL, trimestre smallint NOT NULL,
  semestre smallint NOT NULL, ano_mes char(7) NOT NULL, dia_semana_num smallint NOT NULL, dia smallint NOT NULL);
CREATE TABLE IF NOT EXISTS dw.dim_geografia (
  sk_geografia integer PRIMARY KEY, cod_municipio_ibge bigint, municipio text NOT NULL, uf char(2) NOT NULL, nome_uf text, regiao text);
CREATE TABLE IF NOT EXISTS dw.dim_cnae (
  sk_cnae integer PRIMARY KEY, cnae_principal char(7), cnae_descricao text, cnae_divisao smallint, cnae_secao char(1), cnae_secao_nome text);
CREATE TABLE IF NOT EXISTS dw.dim_situacao (
  sk_situacao integer PRIMARY KEY, cod_situacao_cadastral char(2) NOT NULL, situacao_cadastral text, cod_motivo_situacao char(2), motivo_situacao text);
CREATE TABLE IF NOT EXISTS dw.dim_perfil (
  sk_perfil integer PRIMARY KEY, tipo_estabelecimento text NOT NULL, porte_empresa text, cod_natureza_juridica char(4), natureza_juridica text);

CREATE TABLE IF NOT EXISTS dw.fact_estabelecimento (
  cnpj char(14) PRIMARY KEY, cnpj_basico char(8) NOT NULL,
  sk_tempo_inicio integer NOT NULL REFERENCES dw.dim_tempo, sk_tempo_situacao integer REFERENCES dw.dim_tempo,
  sk_geografia integer NOT NULL REFERENCES dw.dim_geografia, sk_cnae integer NOT NULL REFERENCES dw.dim_cnae,
  sk_situacao integer NOT NULL REFERENCES dw.dim_situacao, sk_perfil integer NOT NULL REFERENCES dw.dim_perfil,
  qtd_estabelecimentos smallint NOT NULL, capital_social_empresa numeric(20,2), dias_ate_baixa integer,
  flag_baixada boolean, flag_capital_outlier boolean, flag_data_inconsistente boolean, ano_inicio smallint NOT NULL);

CREATE TABLE IF NOT EXISTS dw.fact_populacao_municipio_ano (
  cod_municipio bigint NOT NULL, uf char(2) NOT NULL, regiao text, ano smallint NOT NULL, populacao numeric(14,0), fonte_populacao text,
  PRIMARY KEY (cod_municipio, ano));

-- agregados (tabelas carregadas do Spark; equivalentes às visões materializadas — ver mv_* abaixo)
CREATE TABLE IF NOT EXISTS dw.agg_aberturas_uf_mes (uf char(2), regiao text, ano smallint, mes smallint, ano_mes char(7), aberturas bigint, baixadas bigint,
  PRIMARY KEY (uf, ano_mes));
CREATE TABLE IF NOT EXISTS dw.agg_aberturas_uf_ano_taxa (uf char(2), ano smallint, regiao text, aberturas bigint, baixadas bigint, populacao numeric(14,0),
  aberturas_por_100mil double precision, PRIMARY KEY (uf, ano));
CREATE TABLE IF NOT EXISTS dw.agg_setor_ano (ano smallint, cnae_secao char(1), cnae_secao_nome text, aberturas bigint);
CREATE TABLE IF NOT EXISTS dw.agg_sobrevivencia_coorte (ano smallint, porte_empresa text, estabelecimentos bigint, baixados bigint, mediana_dias_ate_baixa double precision);
CREATE TABLE IF NOT EXISTS dw.agg_aberturas_municipio_ano (cod_municipio_ibge bigint, ano smallint, municipio text, uf char(2), aberturas bigint,
  populacao numeric(14,0), aberturas_por_100mil double precision, PRIMARY KEY (cod_municipio_ibge, ano));

-- índices: chaves estrangeiras da fato e colunas mais usadas em filtros
CREATE INDEX IF NOT EXISTS ix_fato_tempo   ON dw.fact_estabelecimento (sk_tempo_inicio);
CREATE INDEX IF NOT EXISTS ix_fato_geo     ON dw.fact_estabelecimento (sk_geografia);
CREATE INDEX IF NOT EXISTS ix_fato_cnae    ON dw.fact_estabelecimento (sk_cnae);
CREATE INDEX IF NOT EXISTS ix_fato_perfil  ON dw.fact_estabelecimento (sk_perfil);
CREATE INDEX IF NOT EXISTS ix_fato_situacao ON dw.fact_estabelecimento (sk_situacao);
CREATE INDEX IF NOT EXISTS ix_fato_ano     ON dw.fact_estabelecimento (ano_inicio);
CREATE INDEX IF NOT EXISTS ix_geo_uf       ON dw.dim_geografia (uf);
CREATE INDEX IF NOT EXISTS ix_tempo_ano_mes ON dw.dim_tempo (ano, mes);
CREATE INDEX IF NOT EXISTS ix_agg_setor_ano ON dw.agg_setor_ano (ano);
CREATE INDEX IF NOT EXISTS ix_agg_sobrev_ano ON dw.agg_sobrevivencia_coorte (ano);
CREATE INDEX IF NOT EXISTS ix_agg_mun_ano  ON dw.agg_aberturas_municipio_ano (ano, aberturas_por_100mil DESC);

-- visões materializadas equivalentes às agregadas da Gold, calculadas sobre o RECORTE da fato (para comparação)
CREATE MATERIALIZED VIEW IF NOT EXISTS dw.mv_aberturas_ano AS
  SELECT t.ano, COUNT(*) AS aberturas FROM dw.fact_estabelecimento f JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo_inicio GROUP BY t.ano;
CREATE MATERIALIZED VIEW IF NOT EXISTS dw.mv_baixas_coorte_porte AS
  SELECT f.ano_inicio AS ano, p.porte_empresa, COUNT(*) AS estabelecimentos, COUNT(*) FILTER (WHERE f.flag_baixada) AS baixados
  FROM dw.fact_estabelecimento f JOIN dw.dim_perfil p ON p.sk_perfil = f.sk_perfil GROUP BY f.ano_inicio, p.porte_empresa;
CREATE MATERIALIZED VIEW IF NOT EXISTS dw.mv_setor_uf AS
  SELECT g.uf, c.cnae_secao, COUNT(*) AS aberturas
  FROM dw.fact_estabelecimento f JOIN dw.dim_geografia g ON g.sk_geografia = f.sk_geografia JOIN dw.dim_cnae c ON c.sk_cnae = f.sk_cnae GROUP BY g.uf, c.cnae_secao;

-- acesso somente leitura para o painel
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'painel_leitura') THEN CREATE ROLE painel_leitura NOLOGIN; END IF;
END $$;
GRANT USAGE ON SCHEMA dw TO painel_leitura;
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO painel_leitura;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw GRANT SELECT ON TABLES TO painel_leitura;
