-- As mesmas 10 consultas, portadas para PostgreSQL (Supabase, esquema dw). Mudanças: dw.* no lugar de gold.* e casts numéricos onde o Spark divide como double.
-- Formato: "-- Qxx | pergunta" abre cada consulta. Recorte analítico: aberturas de 2015 a 2025 (população do IBGE disponível).

-- Q01 | P1: Quantos estabelecimentos abriram por ano entre 2015 e 2025?
SELECT t.ano, COUNT(*) AS aberturas
FROM dw.fact_estabelecimento f JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo_inicio
WHERE f.ano_inicio BETWEEN 2015 AND 2025
GROUP BY t.ano ORDER BY t.ano;

-- Q02 | P1: Qual é a sazonalidade mensal (índice: 1 = média do ano), média 2015–2025?
WITH m AS (
  SELECT t.ano, t.mes, COUNT(*) AS n
  FROM dw.fact_estabelecimento f JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo_inicio
  WHERE f.ano_inicio BETWEEN 2015 AND 2025 GROUP BY t.ano, t.mes),
a AS (SELECT ano, AVG(n) AS media FROM m GROUP BY ano)
SELECT m.mes, AVG(m.n / a.media) AS indice_sazonal
FROM m JOIN a ON a.ano = m.ano GROUP BY m.mes ORDER BY m.mes;

-- Q03 | P2: Quais UFs têm a maior taxa de abertura por 100 mil habitantes em 2025 (ranking)?
SELECT uf, aberturas, populacao, aberturas_por_100mil,
       RANK() OVER (ORDER BY aberturas_por_100mil DESC) AS ranking
FROM dw.agg_aberturas_uf_ano_taxa WHERE ano = 2025 ORDER BY ranking;

-- Q04 | P2: Quais os 10 municípios (≥ 100 mil habitantes) com maior taxa de abertura em 2025?
SELECT municipio, uf, aberturas, populacao, aberturas_por_100mil
FROM dw.agg_aberturas_municipio_ano
WHERE ano = 2025 AND populacao >= 100000
ORDER BY aberturas_por_100mil DESC LIMIT 10;

-- Q05 | P3: Como mudou a participação (%) de cada seção CNAE entre 2015 e 2025?
SELECT cnae_secao_nome,
       100.0 * SUM(CASE WHEN ano = 2015 THEN aberturas END) / MAX(t15) AS pct_2015,
       100.0 * SUM(CASE WHEN ano = 2025 THEN aberturas END) / MAX(t25) AS pct_2025
FROM (SELECT s.*, SUM(CASE WHEN ano = 2015 THEN aberturas END) OVER () AS t15,
                  SUM(CASE WHEN ano = 2025 THEN aberturas END) OVER () AS t25
      FROM dw.agg_setor_ano s WHERE ano IN (2015, 2025) AND cnae_secao IS NOT NULL) x
GROUP BY cnae_secao_nome ORDER BY pct_2025 DESC;

-- Q06 | P4: Que % dos estabelecimentos de cada coorte (ano de início) já foi baixado?
SELECT ano, SUM(estabelecimentos) AS estabelecimentos, SUM(baixados) AS baixados,
       100.0 * SUM(baixados) / SUM(estabelecimentos) AS pct_baixados
FROM dw.agg_sobrevivencia_coorte WHERE ano BETWEEN 2015 AND 2025 GROUP BY ano ORDER BY ano;

-- Q07 | P4: Qual a mediana de dias até a baixa por porte da empresa?
SELECT p.porte_empresa, COUNT(*) AS baixados,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.dias_ate_baixa) AS mediana_dias
FROM dw.fact_estabelecimento f JOIN dw.dim_perfil p ON p.sk_perfil = f.sk_perfil
WHERE f.flag_baixada AND f.dias_ate_baixa IS NOT NULL AND p.porte_empresa IS NOT NULL
GROUP BY p.porte_empresa ORDER BY mediana_dias;

-- Q08 | P1 (janela): Qual a média móvel de 12 meses das aberturas no Brasil?
WITH mensal AS (
  SELECT ano_mes, SUM(aberturas) AS n FROM dw.agg_aberturas_uf_mes WHERE ano BETWEEN 2015 AND 2025 GROUP BY ano_mes)
SELECT ano_mes, n, AVG(n) OVER (ORDER BY ano_mes ROWS BETWEEN 11 PRECEDING AND CURRENT ROW) AS media_movel_12m
FROM mensal ORDER BY ano_mes;

-- Q09 | Nova: Quanto cresceram as aberturas por região de 2015 a 2025?
SELECT regiao,
       SUM(CASE WHEN ano = 2015 THEN aberturas END) AS aberturas_2015,
       SUM(CASE WHEN ano = 2025 THEN aberturas END) AS aberturas_2025,
       100.0 * (SUM(CASE WHEN ano = 2025 THEN aberturas END)::numeric / SUM(CASE WHEN ano = 2015 THEN aberturas END) - 1) AS crescimento_pct
FROM dw.agg_aberturas_uf_ano_taxa WHERE ano IN (2015, 2025) GROUP BY regiao ORDER BY crescimento_pct DESC;

-- Q10 | Nova: Qual a mediana do capital social por natureza jurídica (naturezas com ≥ 1.000 estabelecimentos, sem outliers)?
SELECT p.natureza_juridica, COUNT(*) AS estabelecimentos,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.capital_social_empresa) AS mediana_capital
FROM dw.fact_estabelecimento f JOIN dw.dim_perfil p ON p.sk_perfil = f.sk_perfil
WHERE NOT f.flag_capital_outlier AND f.capital_social_empresa IS NOT NULL AND f.ano_inicio BETWEEN 2015 AND 2025
GROUP BY p.natureza_juridica HAVING COUNT(*) >= 1000 ORDER BY estabelecimentos DESC LIMIT 10;
