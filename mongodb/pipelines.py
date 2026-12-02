"""As 10 consultas analíticas da Gold como pipelines de agregação do MongoDB (recorte no Atlas).

  python mongodb/pipelines.py --rodar [--reps 5]    # executa, mede (tempo total, servidor, latência de rede) e grava saídas
  python mongodb/pipelines.py --validar             # compara cada saída com a do Spark SQL no MESMO recorte
Cada consulta traz a pergunta de origem. Medianas são EXATAS (equivalem ao PERCENTILE_CONT do SQL), não aproximadas.
"""
import argparse, csv, sys, time
from datetime import datetime
from pathlib import Path
import pandas as pd
from dotenv import dotenv_values
from pymongo import MongoClient

RAIZ = Path(__file__).resolve().parents[1]
ANOS = {"$gte": 2015, "$lte": 2025}

def mediana(campo, saida):   # percentil 0,5 contínuo EXATO: ordena o array do grupo e interpola entre os dois valores centrais
    s = "$$s"
    return {"$let": {"vars": {"s": {"$sortArray": {"input": f"${campo}", "sortBy": 1}}}, "in": {"$let": {"vars": {"n": {"$size": s}}, "in": {
        "$let": {"vars": {"pos": {"$multiply": [0.5, {"$subtract": ["$$n", 1]}]}}, "in": {
            "$let": {"vars": {"lo": {"$floor": "$$pos"}, "hi": {"$ceil": "$$pos"}}, "in": {"$add": [
                {"$arrayElemAt": [s, {"$toInt": "$$lo"}]},
                {"$multiply": [{"$subtract": ["$$pos", "$$lo"]},
                               {"$subtract": [{"$arrayElemAt": [s, {"$toInt": "$$hi"}]}, {"$arrayElemAt": [s, {"$toInt": "$$lo"}]}]}]}]}}}}}}}}}


def mediana_rle(campo, total):   # mediana exata de valores agrupados em pares {c: valor, k: contagem} (evita arrays enormes no M0)
    s = {"$sortArray": {"input": f"${campo}", "sortBy": {"c": 1}}}
    def valor_em(pos):    # valor na posição 0-based `pos` da lista expandida: 1º par cuja contagem acumulada ultrapassa pos
        return {"$getField": {"field": "val", "input": {"$reduce": {"input": s, "initialValue": {"tot": 0, "val": None}, "in": {
            "tot": {"$add": ["$$value.tot", "$$this.k"]},
            "val": {"$cond": [{"$and": [{"$eq": ["$$value.val", None]}, {"$gt": [{"$add": ["$$value.tot", "$$this.k"]}, pos]}]}, "$$this.c", "$$value.val"]}}}}}}
    return {"$let": {"vars": {"pos": {"$multiply": [0.5, {"$subtract": [f"${total}", 1]}]}}, "in": {
        "$let": {"vars": {"lo": {"$floor": "$$pos"}, "hi": {"$ceil": "$$pos"}}, "in": {"$let": {"vars": {"vlo": valor_em("$$lo"), "vhi": valor_em("$$hi")}, "in": {
            "$add": ["$$vlo", {"$multiply": [{"$subtract": ["$$pos", "$$lo"]}, {"$subtract": ["$$vhi", "$$vlo"]}]}]}}}}}}}

PIPELINES = {
 "Q01": ("estabelecimentos", [  # P1: aberturas por ano
    {"$match": {"tempo.ano": ANOS}}, {"$group": {"_id": "$tempo.ano", "aberturas": {"$sum": 1}}},
    {"$project": {"_id": 0, "ano": "$_id", "aberturas": 1}}, {"$sort": {"ano": 1}}]),
 "Q02": ("estabelecimentos", [  # P1: índice sazonal mensal (1 = média do ano)
    {"$match": {"tempo.ano": ANOS}}, {"$group": {"_id": {"ano": "$tempo.ano", "mes": "$tempo.mes"}, "n": {"$sum": 1}}},
    {"$setWindowFields": {"partitionBy": "$_id.ano", "output": {"media": {"$avg": "$n"}}}},
    {"$group": {"_id": "$_id.mes", "indice_sazonal": {"$avg": {"$divide": ["$n", "$media"]}}}},
    {"$project": {"_id": 0, "mes": "$_id", "indice_sazonal": 1}}, {"$sort": {"mes": 1}}]),
 "Q03": ("agg_aberturas_uf_ano_taxa", [  # P2: ranking de UFs por taxa em 2025
    {"$match": {"ano": 2025}}, {"$setWindowFields": {"sortBy": {"aberturas_por_100mil": -1}, "output": {"ranking": {"$rank": {}}}}},
    {"$project": {"_id": 0, "uf": 1, "aberturas": 1, "populacao": 1, "aberturas_por_100mil": 1, "ranking": 1}}, {"$sort": {"ranking": 1}}]),
 "Q04": ("agg_aberturas_municipio_ano", [  # P2: 10 municípios (>= 100 mil hab.) com maior taxa em 2025
    {"$match": {"ano": 2025, "populacao": {"$gte": 100000}}}, {"$sort": {"aberturas_por_100mil": -1}}, {"$limit": 10},
    {"$project": {"_id": 0, "municipio": 1, "uf": 1, "aberturas": 1, "populacao": 1, "aberturas_por_100mil": 1}}]),
 "Q05": ("agg_setor_ano", [  # P3: participação (%) das seções CNAE em 2015 e 2025
    {"$match": {"ano": {"$in": [2015, 2025]}, "cnae_secao": {"$ne": None}}},
    {"$setWindowFields": {"partitionBy": "$ano", "output": {"total": {"$sum": "$aberturas"}}}},
    {"$group": {"_id": "$cnae_secao_nome",
                "pct_2015": {"$sum": {"$cond": [{"$eq": ["$ano", 2015]}, {"$multiply": [100, {"$divide": ["$aberturas", "$total"]}]}, 0]}},
                "pct_2025": {"$sum": {"$cond": [{"$eq": ["$ano", 2025]}, {"$multiply": [100, {"$divide": ["$aberturas", "$total"]}]}, 0]}}}},
    {"$project": {"_id": 0, "cnae_secao_nome": "$_id", "pct_2015": 1, "pct_2025": 1}}, {"$sort": {"pct_2025": -1}}]),
 "Q06": ("agg_sobrevivencia_coorte", [  # P4: % de baixados por coorte
    {"$match": {"ano": ANOS}}, {"$group": {"_id": "$ano", "estabelecimentos": {"$sum": "$estabelecimentos"}, "baixados": {"$sum": "$baixados"}}},
    {"$project": {"_id": 0, "ano": "$_id", "estabelecimentos": 1, "baixados": 1,
                  "pct_baixados": {"$multiply": [100, {"$divide": ["$baixados", "$estabelecimentos"]}]}}}, {"$sort": {"ano": 1}}]),
 "Q07": ("estabelecimentos", [  # P4: mediana de dias até a baixa por porte
    {"$match": {"flag_baixada": True, "dias_ate_baixa": {"$ne": None}, "perfil.porte_empresa": {"$ne": None}}},
    {"$group": {"_id": "$perfil.porte_empresa", "baixados": {"$sum": 1}, "v": {"$push": "$dias_ate_baixa"}}},
    {"$project": {"_id": 0, "porte_empresa": "$_id", "baixados": 1, "mediana_dias": mediana("v", "m")}}, {"$sort": {"mediana_dias": 1}}]),
 "Q08": ("agg_aberturas_uf_mes", [  # P1: média móvel de 12 meses
    {"$match": {"ano": ANOS}}, {"$group": {"_id": "$ano_mes", "n": {"$sum": "$aberturas"}}}, {"$project": {"_id": 0, "ano_mes": "$_id", "n": 1}},
    {"$setWindowFields": {"sortBy": {"ano_mes": 1}, "output": {"media_movel_12m": {"$avg": "$n", "window": {"documents": [-11, "current"]}}}}},
    {"$sort": {"ano_mes": 1}}]),
 "Q09": ("agg_aberturas_uf_ano_taxa", [  # nova: crescimento por região 2015 -> 2025
    {"$match": {"ano": {"$in": [2015, 2025]}}},
    {"$group": {"_id": "$regiao", "aberturas_2015": {"$sum": {"$cond": [{"$eq": ["$ano", 2015]}, "$aberturas", 0]}},
                "aberturas_2025": {"$sum": {"$cond": [{"$eq": ["$ano", 2025]}, "$aberturas", 0]}}}},
    {"$project": {"_id": 0, "regiao": "$_id", "aberturas_2015": 1, "aberturas_2025": 1,
                  "crescimento_pct": {"$multiply": [100, {"$subtract": [{"$divide": ["$aberturas_2025", "$aberturas_2015"]}, 1]}]}}},
    {"$sort": {"crescimento_pct": -1}}]),
 "Q10": ("estabelecimentos", [  # nova: mediana do capital social por natureza jurídica (>= 1.000 estab., sem outliers)
    {"$match": {"flag_capital_outlier": False, "capital_social_empresa": {"$ne": None}, "tempo.ano": ANOS}},
    {"$group": {"_id": {"n": "$perfil.natureza_juridica", "c": "$capital_social_empresa"}, "k": {"$sum": 1}}},      # valores distintos + contagem
    {"$group": {"_id": "$_id.n", "estabelecimentos": {"$sum": "$k"}, "v": {"$push": {"c": "$_id.c", "k": "$k"}}}},
    {"$match": {"estabelecimentos": {"$gte": 1000}}},
    {"$project": {"_id": 0, "natureza_juridica": "$_id", "estabelecimentos": 1, "mediana_capital": mediana_rle("v", "estabelecimentos")}},
    {"$sort": {"estabelecimentos": -1}}, {"$limit": 10}]),
}

def conectar(uri_chave="MONGODB_URI_CARGA"):
    env = dotenv_values(RAIZ / ".env"); return MongoClient(env[uri_chave], serverSelectionTimeoutMS=20000)[env.get("MONGODB_DB") or "dw_cnpj"]

def tempo_servidor_ms(db, col, pipe):
    try:
        r = db.command({"explain": {"aggregate": col, "pipeline": pipe, "cursor": {}, "allowDiskUse": True}, "verbosity": "executionStats"})
        if "executionStats" in r: return r["executionStats"].get("executionTimeMillis")
        for st in r.get("stages", []):
            if "$cursor" in st: return st["$cursor"].get("executionStats", {}).get("executionTimeMillis")
    except Exception: return None

def rodar(reps):
    db = conectar(); (RAIZ / "benchmarks/saidas_atlas").mkdir(parents=True, exist_ok=True); linhas = []
    lat = []
    for _ in range(5):
        t = time.perf_counter(); db.client.admin.command("ping"); lat.append((time.perf_counter() - t) * 1000)
    lat_ms = round(sorted(lat)[len(lat) // 2], 1); print(f"latência de rede (ping, mediana de 5): {lat_ms} ms")
    for cod, (col, pipe) in PIPELINES.items():
        ts = []
        for rep in range(1, reps + 1):
            t0 = time.perf_counter(); rows = list(db[col].aggregate(pipe, allowDiskUse=True)); dt = time.perf_counter() - t0; ts.append(dt)
            linhas.append({"Experimento": "CONSULTAS", "Tecnologia": "mongodb_atlas", "Formato": "documento", "Fração_dados": "recorte", "Executores": "",
                           "Repetição": rep, "Tempo_s": round(dt, 4), "consulta": cod, "linhas_resultado": len(rows), "latencia_rede_ms": lat_ms,
                           "tempo_servidor_ms": tempo_servidor_ms(db, col, pipe) if rep == reps else "", "observacao": "fria" if rep == 1 else ""})
        pd.DataFrame(rows).to_csv(RAIZ / f"benchmarks/saidas_atlas/mongodb_{cod}.csv", index=False)
        print(cod, [round(t, 3) for t in ts], flush=True)
    pd.DataFrame(linhas).to_csv(RAIZ / "benchmarks/resultados_atlas.csv", index=False)

def validar():
    ok = True; ref_dir = RAIZ / "benchmarks/spark_export/saidas_gold_recorte"
    for cod in PIPELINES:
        a = pd.read_csv(RAIZ / f"benchmarks/saidas_atlas/mongodb_{cod}.csv"); b = pd.read_csv(ref_dir / f"spark_sql_recorte_{cod}.csv")
        problema = ""
        if len(a) != len(b): problema = f"{len(a)} x {len(b)} linhas"
        else:
            for c in b.columns:
                if c not in a.columns: problema = f"coluna ausente {c}"; break
                if pd.api.types.is_numeric_dtype(b[c]):
                    if not (((a[c].fillna(0) - b[c].fillna(0)).abs() <= 1e-6 * b[c].abs().fillna(0).clip(lower=1)).all()): problema = f"valores diferentes em {c}"; break
                elif not (a[c].fillna("").astype(str).values == b[c].fillna("").astype(str).values).all(): problema = f"texto diferente em {c}"; break
        print(f"{cod}: {'IGUAL ao Spark SQL' if not problema else 'DIFERENTE — ' + problema}"); ok &= not problema
    sys.exit(0 if ok else 1)

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--rodar", action="store_true"); ap.add_argument("--validar", action="store_true"); ap.add_argument("--reps", type=int, default=5)
    a = ap.parse_args()
    if a.rodar: rodar(a.reps)
    if a.validar: validar()
