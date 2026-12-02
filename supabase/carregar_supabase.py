"""Carrega o recorte da Gold no Supabase (PostgreSQL): DDL -> dimensões -> fato -> agregados -> visões materializadas.
Usa COPY (psycopg). Registra tempos de carga em benchmarks/carga_tempos.csv e tamanhos ocupados.

python supabase/carregar_supabase.py [--dados data/gold_export]
"""
import argparse, csv, sys, time
from datetime import datetime
from pathlib import Path
import pyarrow.parquet as pq
import psycopg
from dotenv import dotenv_values

RAIZ = Path(__file__).resolve().parents[1]
ap = argparse.ArgumentParser(); ap.add_argument("--dados", default=str(RAIZ / "data/gold_export")); a = ap.parse_args()
url = dotenv_values(RAIZ / ".env").get("SUPABASE_DB_URL")
if not url: sys.exit("SUPABASE_DB_URL vazia no .env")
ORDEM = ["dim_tempo", "dim_geografia", "dim_cnae", "dim_situacao", "dim_perfil", "fact_estabelecimento", "fact_populacao_municipio_ano",
         "agg_aberturas_uf_mes", "agg_aberturas_uf_ano_taxa", "agg_setor_ano", "agg_sobrevivencia_coorte", "agg_aberturas_municipio_ano"]
tempos = []
with psycopg.connect(url, autocommit=False, connect_timeout=30) as con, con.cursor() as cur:
    cur.execute((RAIZ / "supabase/schema.sql").read_text()); con.commit()
    cur.execute("TRUNCATE " + ", ".join(f"dw.{t}" for t in ORDEM) + " CASCADE"); con.commit()
    for t in ORDEM:                                   # dimensões antes da fato (chaves estrangeiras)
        arq = list((Path(a.dados) / t).glob("*.parquet"))
        if not arq: sys.exit(f"sem parquet para {t}")
        pf = pq.ParquetFile(arq[0]); cols = [c for c in pf.schema_arrow.names]
        t0 = time.perf_counter(); n = 0
        with cur.copy(f"COPY dw.{t} ({', '.join(cols)}) FROM STDIN") as cp:
            for lote in pf.iter_batches(batch_size=20000):
                for linha in zip(*[lote.column(i).to_pylist() for i in range(len(cols))]):
                    cp.write_row(linha); n += 1
        con.commit(); dt = time.perf_counter() - t0
        tempos.append({"tabela": t, "linhas": n, "segundos": round(dt, 2), "linhas_por_s": round(n / dt) if dt else 0, "data": datetime.now().isoformat(timespec="seconds")})
        print(f"{t}: {n:,} linhas em {dt:.1f}s", flush=True)
    t0 = time.perf_counter()
    for mv in ["mv_aberturas_ano", "mv_baixas_coorte_porte", "mv_setor_uf"]:
        cur.execute(f"REFRESH MATERIALIZED VIEW dw.{mv}")
    con.commit(); tempos.append({"tabela": "(refresh das visões materializadas)", "linhas": "", "segundos": round(time.perf_counter() - t0, 2), "linhas_por_s": "", "data": datetime.now().isoformat(timespec="seconds")})
    cur.execute("ANALYZE"); con.commit()
    cur.execute("SELECT pg_database_size(current_database())"); total = cur.fetchone()[0]
    cur.execute("""SELECT relname, pg_total_relation_size(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                   WHERE n.nspname = 'dw' AND relkind IN ('r','m') ORDER BY 2 DESC""")
    tam = cur.fetchall()
with open(RAIZ / "benchmarks/carga_supabase_tempos.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(tempos[0])); w.writeheader(); w.writerows(tempos)
with open(RAIZ / "benchmarks/tamanho_supabase.csv", "w", newline="") as f:
    w = csv.writer(f); w.writerow(["objeto", "bytes"]); w.writerow(["(banco inteiro: pg_database_size)", total]); w.writerows(tam)
print(f"pg_database_size = {total/1e6:.1f} MB | carga total {sum(t['segundos'] for t in tempos):.1f}s")
