-- Equivalentes das consultas Q01, Q06 e Q07 sobre a SILVER (tabela achatada, sem joins), para comparar Silver x Gold.
-- S01 | Equivalente à Q01
SELECT ano_inicio AS ano, COUNT(*) AS aberturas FROM silver WHERE ano_inicio BETWEEN 2015 AND 2025 GROUP BY ano_inicio ORDER BY ano_inicio;
-- S06 | Equivalente à Q06
SELECT ano_inicio AS ano, COUNT(*) AS estabelecimentos, COUNT(CASE WHEN flag_baixada_com_data THEN 1 END) AS baixados,
       100.0 * COUNT(CASE WHEN flag_baixada_com_data THEN 1 END) / COUNT(*) AS pct_baixados
FROM silver WHERE ano_inicio BETWEEN 2015 AND 2025 GROUP BY ano_inicio ORDER BY ano_inicio;
-- S07 | Equivalente à Q07
SELECT porte_empresa, COUNT(*) AS baixados, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY dias_ate_baixa) AS mediana_dias
FROM silver WHERE flag_baixada_com_data AND dias_ate_baixa IS NOT NULL AND porte_empresa IS NOT NULL
GROUP BY porte_empresa ORDER BY mediana_dias;
