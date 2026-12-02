"""Consolida os resultados dos benchmarks (Spark e, depois, Supabase/MongoDB) em benchmarks/resultados.csv.

Estrutura mínima do PDF: Experimento, Tecnologia, Formato, Fração_dados, Executores, Repetição, Tempo_s
+ colunas recomendadas: consulta, memoria_mb, shuffle_mb, tarefas, linhas_resultado, latencia_rede_ms, tempo_servidor_ms, observacao.
Lê o export bruto do Spark (que mistura linhas de 10 e 11 campos) e grava um CSV tabular único.
"""
import csv, sys
from pathlib import Path
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
COLS = ["Experimento", "Tecnologia", "Formato", "Fração_dados", "Executores", "Repetição", "Tempo_s", "consulta", "memoria_mb",
        "shuffle_mb", "tarefas", "linhas_resultado", "latencia_rede_ms", "tempo_servidor_ms", "observacao"]
H10 = ["Experimento", "Tecnologia", "Formato", "Fração_dados", "Executores", "Repetição", "Tempo_s", "consulta", "linhas_resultado", "observacao"]
H11 = ["Experimento", "Tecnologia", "Formato", "Fração_dados", "Executores", "Repetição", "Tempo_s", "shuffle_mb", "tarefas", "linhas_resultado", "observacao"]
linhas = []
with open(RAIZ / "benchmarks/spark_export/benchmarks_spark.csv", newline="") as f:      # experimentos do Spark (linhas de 10 e 11 campos)
    for i, r in enumerate(csv.reader(f)):
        if i == 0 or not r: continue
        h = H10 if len(r) == 10 else H11 if len(r) == 11 else None
        if h is None: sys.exit(f"linha {i}: {len(r)} campos")
        d = dict(zip(h, r))
        if d["Experimento"] != "CONSULTAS": linhas.append(d)           # as consultas vêm das execuções refeitas abaixo
partes = [pd.DataFrame(linhas)]
for arq in ["spark_export/benchmarks_spark_gold.csv", "spark_export/benchmarks_spark_gold_recorte.csv", "resultados_supabase.csv", "resultados_atlas.csv"]:
    partes.append(pd.read_csv(RAIZ / "benchmarks" / arq))
df = pd.concat(partes, ignore_index=True).reindex(columns=COLS)
df["hardware"] = "Spark: servidor WSL2/Docker (Ryzen 7 8845HS, 8 GB p/ contêineres, YARN 4,2 GB, SSD SATA); Supabase Free e Atlas M0: nuvem, acesso do Mac"
df["data_execucao"] = "2026-12-02"
df.to_csv(RAIZ / "benchmarks/resultados.csv", index=False)
print(len(df), "linhas ->", RAIZ / "benchmarks/resultados.csv")
print(df.groupby(["Experimento", "Tecnologia"]).size().to_string())
