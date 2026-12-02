"""Carrega o recorte da Gold no MongoDB Atlas (M0, 512 MB): fatos desnormalizados + coleções de agregados + população (referenciada).

Modelo de documentos
  estabelecimentos  : 1 documento por estabelecimento (_id = CNPJ) com dimensões EMBUTIDAS (tempo, local, cnae, situacao, perfil)
                      -> as consultas analíticas filtram/agrupam por esses atributos sem joins; dimensões têm baixa cardinalidade, então a
                         duplicação é barata e rende leituras de uma só coleção.
  agg_*             : coleções de agregados (calculados sobre a base inteira no Spark), uma linha por documento.
  populacao         : REFERENCIADA (município x ano), usada com $lookup quando preciso: é grande (61 mil linhas), muda por ano e é
                      compartilhada por todos os estabelecimentos do município.
Interrompe a carga se dados + índices passarem de 400 MB.

python mongodb/carregar_atlas.py [--dados data/gold_export]
"""
import argparse, csv, sys, time
from datetime import datetime
from pathlib import Path
import pyarrow.parquet as pq
from dotenv import dotenv_values
from pymongo import MongoClient, ASCENDING, DESCENDING

RAIZ = Path(__file__).resolve().parents[1]
ap = argparse.ArgumentParser(); ap.add_argument("--dados", default=str(RAIZ / "data/gold_export")); ap.add_argument("--limite-mb", type=float, default=400); a = ap.parse_args()
env = dotenv_values(RAIZ / ".env"); db = MongoClient(env["MONGODB_URI_CARGA"], serverSelectionTimeoutMS=20000)[env.get("MONGODB_DB") or "dw_cnpj"]
cli = db.client
def tamanho_mb():
    s = db.command("dbStats"); return (s["dataSize"] + s["indexSize"]) / 1e6, s["storageSize"] / 1e6, s["indexSize"] / 1e6
def ler(t):
    arq = list((Path(a.dados) / t).glob("*.parquet"))
    if not arq: sys.exit(f"sem parquet para {t}")
    return pq.ParquetFile(arq[0])
def carregar(nome, pf, transforma=None, lote=5000):
    col = db[nome]; col.drop(); t0 = time.perf_counter(); n = 0; buf = []
    for b in pf.iter_batches(batch_size=lote):
        docs = b.to_pylist()
        docs = [transforma(d) for d in docs] if transforma else docs
        col.insert_many(docs, ordered=False); n += len(docs)
        if n % 100000 < lote and tamanho_mb()[0] > a.limite_mb: sys.exit(f"ABORTADO: {nome} passou de {a.limite_mb} MB")
    dt = time.perf_counter() - t0
    print(f"{nome}: {n:,} documentos em {dt:.1f}s ({n/dt:,.0f}/s)", flush=True)
    return {"colecao": nome, "documentos": n, "segundos": round(dt, 2), "docs_por_s": round(n / dt) if dt else 0, "data": datetime.now().isoformat(timespec="seconds")}

# O M0 mede os dados LÓGICOS (BSON sem compressão): 873 B/doc com todas as descrições embutidas estouravam 400 MB.
# Decisão embutir x referenciar: ficam EMBUTIDOS os atributos usados para filtrar/agrupar (códigos e rótulos curtos);
# as descrições longas e repetidas (descrição do CNAE, motivo da situação, nome da UF, data por extenso) NÃO são duplicadas
# em cada documento: ficam nas coleções de referência `dim_*` e são obtidas com $lookup quando necessárias.
DESCARTAR = {"tempo": ["data"], "local": ["nome_uf"], "cnae": ["cnae_descricao", "cnae_secao_nome", "cnae_divisao"], "situacao": ["motivo_situacao"]}
def doc_fato(d):
    d["_id"] = d.pop("cnpj")
    for bloco, campos in DESCARTAR.items():
        for c in campos: d[bloco].pop(c, None)
    return d
tempos = [carregar("estabelecimentos", ler("estabelecimentos_denorm"), doc_fato)]
for t in ["agg_aberturas_uf_mes", "agg_aberturas_uf_ano_taxa", "agg_setor_ano", "agg_sobrevivencia_coorte", "agg_aberturas_municipio_ano"]:
    tempos.append(carregar(t, ler(t)))
tempos.append(carregar("populacao", ler("fact_populacao_municipio_ano")))
for t in ["dim_cnae", "dim_situacao", "dim_perfil"]:      # referenciadas: descrições completas (pequenas)
    tempos.append(carregar(t, ler(t)))

t0 = time.perf_counter(); E = db["estabelecimentos"]
E.create_index([("tempo.ano", ASCENDING), ("local.uf", ASCENDING)], name="ix_ano_uf")
E.create_index([("cnae.cnae_secao", ASCENDING), ("tempo.ano", ASCENDING)], name="ix_secao_ano")
E.create_index([("perfil.porte_empresa", ASCENDING), ("flag_baixada", ASCENDING)], name="ix_porte_baixada")
E.create_index([("local.cod_municipio_ibge", ASCENDING), ("tempo.ano", ASCENDING)], name="ix_municipio_ano")
db["agg_aberturas_uf_ano_taxa"].create_index([("ano", ASCENDING), ("uf", ASCENDING)], unique=True)
db["agg_aberturas_uf_mes"].create_index([("uf", ASCENDING), ("ano_mes", ASCENDING)], unique=True)
db["agg_aberturas_municipio_ano"].create_index([("ano", ASCENDING), ("aberturas_por_100mil", DESCENDING)])
db["agg_setor_ano"].create_index([("ano", ASCENDING)]); db["agg_sobrevivencia_coorte"].create_index([("ano", ASCENDING)])
db["populacao"].create_index([("cod_municipio", ASCENDING), ("ano", ASCENDING)], unique=True)
tempos.append({"colecao": "(criação dos índices)", "documentos": "", "segundos": round(time.perf_counter() - t0, 2), "docs_por_s": "", "data": datetime.now().isoformat(timespec="seconds")})
dados_idx, armaz, idx = tamanho_mb()
with open(RAIZ / "benchmarks/carga_atlas_tempos.csv", "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(tempos[0])); w.writeheader(); w.writerows(tempos)
st = db.command("dbStats")
with open(RAIZ / "benchmarks/tamanho_atlas.csv", "w", newline="") as f:
    w = csv.writer(f); w.writerow(["metrica", "mb"])
    for k in ["dataSize", "storageSize", "indexSize"]: w.writerow([k, round(st[k] / 1e6, 2)])
    w.writerow(["dados+indices", round(dados_idx, 2)])
    for c in db.list_collection_names():
        s = db.command("collStats", c); w.writerow([f"{c} (dados+índices)", round((s["size"] + s["totalIndexSize"]) / 1e6, 2)])
print(f"dados+índices = {dados_idx:.1f} MB (limite do M0: 512 MB) | armazenamento em disco {armaz:.1f} MB | índices {idx:.1f} MB")
