"""Roda as 10 consultas (supabase/consultas.sql) no Supabase: 5 repetições (1ª = fria), tempo total, tempo do servidor (EXPLAIN ANALYZE),
latência de rede (SELECT 1) e validação das saídas contra o Spark SQL no MESMO recorte.

python supabase/rodar_consultas.py [--reps 5]
"""
import argparse, re, sys, time
from pathlib import Path
import pandas as pd
import psycopg
from dotenv import dotenv_values

RAIZ = Path(__file__).resolve().parents[1]
ap = argparse.ArgumentParser(); ap.add_argument("--reps", type=int, default=5); a = ap.parse_args()
url = dotenv_values(RAIZ / ".env")["SUPABASE_DB_URL"]
partes = re.split(r"^-- (Q\d+) \| ", (RAIZ / "supabase/consultas.sql").read_text(), flags=re.M)
consultas = [(partes[i], partes[i + 1].split("\n", 1)[1].strip().rstrip(";")) for i in range(1, len(partes), 2)]
(RAIZ / "benchmarks/saidas_supabase").mkdir(parents=True, exist_ok=True); linhas = []; planos = {}
with psycopg.connect(url, connect_timeout=30, autocommit=True) as con, con.cursor() as cur:
    cur.execute("SET statement_timeout = '120s'")
    lat = []
    for _ in range(7):
        t = time.perf_counter(); cur.execute("SELECT 1"); cur.fetchall(); lat.append((time.perf_counter() - t) * 1000)
    lat_ms = round(sorted(lat)[len(lat) // 2], 1); print(f"latência de rede (SELECT 1, mediana de 7): {lat_ms} ms")
    for cod, sql in consultas:
        ts = []
        for rep in range(1, a.reps + 1):
            t0 = time.perf_counter(); cur.execute(sql); rows = cur.fetchall(); dt = time.perf_counter() - t0; ts.append(dt); cols = [d.name for d in cur.description]
            srv = ""
            if rep == a.reps:     # tempo do servidor + plano (EXPLAIN ANALYZE) na última repetição
                cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) " + sql); plano = "\n".join(r[0] for r in cur.fetchall()); planos[cod] = plano
                m = re.search(r"Execution Time: ([\d.]+) ms", plano); srv = float(m.group(1)) if m else ""
            linhas.append({"Experimento": "CONSULTAS", "Tecnologia": "supabase_postgres", "Formato": "relacional_estrela", "Fração_dados": "recorte",
                           "Executores": "", "Repetição": rep, "Tempo_s": round(dt, 4), "consulta": cod, "linhas_resultado": len(rows),
                           "latencia_rede_ms": lat_ms, "tempo_servidor_ms": srv, "observacao": "fria" if rep == 1 else ""})
        pd.DataFrame(rows, columns=cols).astype({c: "float64" for c in cols if rows and isinstance(rows[0][cols.index(c)], __import__("decimal").Decimal)}).to_csv(
            RAIZ / f"benchmarks/saidas_supabase/supabase_{cod}.csv", index=False)
        print(cod, [round(t, 3) for t in ts], flush=True)
pd.DataFrame(linhas).to_csv(RAIZ / "benchmarks/resultados_supabase.csv", index=False)
(RAIZ / "benchmarks/planos_supabase.txt").write_text("\n\n".join(f"===== {k}\n{v}" for k, v in planos.items()))

# validação contra o Spark SQL (mesmo recorte)
ok = True
for cod, _ in consultas:
    x = pd.read_csv(RAIZ / f"benchmarks/saidas_supabase/supabase_{cod}.csv"); y = pd.read_csv(RAIZ / f"benchmarks/spark_export/saidas_gold_recorte/spark_sql_recorte_{cod}.csv")
    pb = ""
    if len(x) != len(y): pb = f"{len(x)} x {len(y)} linhas"
    else:
        for c in y.columns:
            if c not in x.columns: pb = f"coluna ausente {c}"; break
            if pd.api.types.is_numeric_dtype(y[c]):
                if not (((x[c].fillna(0) - y[c].fillna(0)).abs() <= 1e-6 * y[c].abs().fillna(0).clip(lower=1)).all()): pb = f"valores diferentes em {c}"; break
            elif not (x[c].fillna("").astype(str).values == y[c].fillna("").astype(str).values).all(): pb = f"texto diferente em {c}"; break
    print(f"{cod}: {'IGUAL ao Spark SQL' if not pb else 'DIFERENTE — ' + pb}"); ok &= not pb
sys.exit(0 if ok else 1)
