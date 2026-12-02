"""Coleta automatizada e reprodutível do CNPJ (Receita Federal) -> camada bronze em Parquet.

Uso:
    python src/coleta.py                 # recorte completo (≈ 6 GB de ZIPs)
    python src/coleta.py --amostra       # só 1 arquivo de cada tipo (teste rápido, ≈ 450 MB)
    python src/coleta.py --competencia 2026-09

O que faz:
  1. lista os arquivos da competência via WebDAV (PROPFIND) e obtém o tamanho oficial de cada ZIP;
  2. baixa com retomada (Range), repetição com backoff e verificação de tamanho (pula o que já está ok);
  3. descompacta, lê o CSV (';', latin-1, sem cabeçalho) com DuckDB e grava Parquet em data/bronze
     (Estabelecimentos particionado por ano_inicio/uf; Empresas e tabelas de domínio sem partição);
  4. registra metadados (data, URL, arquivos, linhas, colunas, bytes) em data/bronze/metadados_coleta.csv;
  5. compara tamanho em disco e tempo de leitura CSV x Parquet (data/bronze/benchmark_csv_parquet.csv).
"""
from __future__ import annotations

import argparse
import re
import sys
import time
import zipfile
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as cfg  # noqa: E402

AUTH = (cfg.RFB_TOKEN, "")
ZIPS = cfg.BRONZE / "_zips"
TMP = cfg.BRONZE / "_tmp"
PQ_ESTAB = cfg.BRONZE / "estabelecimentos"
PQ_EMP = cfg.BRONZE / "empresas"
PQ_DOM = cfg.BRONZE / "dominios"


# ------------------------------------------------------------------ download
def listar_remoto(competencia: str) -> dict[str, int]:
    """Retorna {nome_do_zip: tamanho_em_bytes} da pasta da competência."""
    url = f"{cfg.RFB_WEBDAV}/{competencia}/"
    r = requests.request("PROPFIND", url, headers={"Depth": "1"}, auth=AUTH, timeout=60)
    r.raise_for_status()
    out = {}
    for resp in re.findall(r"<d:response>.*?</d:response>", r.text, re.S):
        href = re.search(r"<d:href>([^<]*)", resp).group(1)
        tam = re.search(r"getcontentlength>(\d+)", resp)
        if href.endswith(".zip") and tam:
            out[href.rsplit("/", 1)[-1]] = int(tam.group(1))
    if not out:
        raise RuntimeError(f"Nenhum ZIP encontrado em {url}")
    return out


def baixar(nome: str, tamanho: int, competencia: str, tentativas: int = 6) -> Path:
    """Baixa um ZIP com retomada e backoff exponencial; pula se já estiver completo."""
    ZIPS.mkdir(parents=True, exist_ok=True)
    destino = ZIPS / competencia / nome
    destino.parent.mkdir(parents=True, exist_ok=True)
    if destino.exists() and destino.stat().st_size == tamanho and zipfile.is_zipfile(destino):
        print(f"  [ok ] {nome} já baixado ({tamanho/1e6:.1f} MB)")
        return destino
    url = f"{cfg.RFB_WEBDAV}/{competencia}/{nome}"
    parcial = destino.with_suffix(".part")
    for t in range(1, tentativas + 1):
        try:
            ja = parcial.stat().st_size if parcial.exists() else 0
            hdr = {"Range": f"bytes={ja}-"} if ja else {}
            with requests.get(url, headers=hdr, auth=AUTH, stream=True, timeout=(30, 120)) as r:
                if r.status_code == 416:      # já tem tudo
                    ja = tamanho
                else:
                    r.raise_for_status()
                    if r.status_code == 200:  # servidor ignorou Range -> recomeça
                        ja = 0
                    with open(parcial, "ab" if ja else "wb") as f:
                        for bloco in r.iter_content(1 << 20):
                            f.write(bloco)
            if parcial.stat().st_size != tamanho:
                raise IOError(f"tamanho {parcial.stat().st_size} != esperado {tamanho}")
            parcial.rename(destino)
            if not zipfile.is_zipfile(destino):
                destino.unlink()
                raise IOError("ZIP corrompido")
            print(f"  [baixou] {nome} ({tamanho/1e6:.1f} MB)")
            return destino
        except Exception as e:  # noqa: BLE001
            espera = min(60, 2 ** t)
            print(f"  [falha {t}/{tentativas}] {nome}: {e} -> nova tentativa em {espera}s")
            time.sleep(espera)
    raise RuntimeError(f"Não foi possível baixar {nome}")


def extrair(zip_path: Path) -> Path:
    """Descompacta o CSV e o recodifica de latin-1 para UTF-8 em streaming.

    O arquivo de origem declara ISO-8859-1, mas o decodificador estrito do DuckDB rejeita alguns
    bytes (há trechos com mistura de codificações). Decodificar byte a byte como latin-1 nunca
    falha e preserva a estrutura de linhas/colunas; caracteres já em UTF-8 viram "mojibake"
    (registrado como limitação de qualidade na EDA).
    """
    TMP.mkdir(parents=True, exist_ok=True)
    destino = TMP / (zip_path.stem + ".utf8.csv")
    with zipfile.ZipFile(zip_path) as z, z.open(z.namelist()[0]) as ent, open(destino, "wb") as out:
        while bloco := ent.read(1 << 24):
            out.write(bloco.decode("latin-1").encode("utf-8"))
    return destino


# ------------------------------------------------------------------ conversão
def _cols_sql(cols: list[str]) -> str:
    return "{" + ", ".join(f"'{c}': 'VARCHAR'" for c in cols) + "}"


def ler_csv_sql(csv: Path, cols: list[str]) -> str:
    return (f"read_csv('{csv}', delim=';', quote='\"', escape='\"', header=false, encoding='utf-8', "
            f"columns={_cols_sql(cols)}, null_padding=true, parallel=false, ignore_errors=false)")


def converter_estabelecimentos(con, csv: Path, stem: str) -> tuple[int, int]:
    """CSV -> Parquet particionado por ano_inicio/uf. Retorna (linhas_lidas, linhas_gravadas)."""
    src = ler_csv_sql(csv, cfg.COLS_ESTABELECIMENTOS)
    lidas = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    con.execute(f"""
        COPY (
            SELECT *, substr(data_inicio_atividade, 1, 4) AS ano_inicio
            FROM {src}
            WHERE substr(data_inicio_atividade, 1, 4) BETWEEN '{cfg.ANO_INICIO_MIN}' AND '{cfg.ANO_INICIO_MAX}'
        ) TO '{PQ_ESTAB}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (ano_inicio, uf),
                           FILENAME_PATTERN '{stem}_{{i}}', OVERWRITE_OR_IGNORE true)
    """)
    gravadas = con.execute(f"SELECT count(*) FROM read_parquet('{PQ_ESTAB}/**/{stem}_*.parquet', hive_partitioning=true)").fetchone()[0]
    return lidas, gravadas


def converter_simples(con, csv: Path, cols: list[str], destino: Path) -> tuple[int, int]:
    destino.parent.mkdir(parents=True, exist_ok=True)
    src = ler_csv_sql(csv, cols)
    con.execute(f"COPY (SELECT * FROM {src}) TO '{destino}' (FORMAT parquet, COMPRESSION zstd)")
    n = con.execute(f"SELECT count(*) FROM read_parquet('{destino}')").fetchone()[0]
    return n, n


def pasta_bytes(p: Path, padrao: str = "*") -> int:
    return sum(f.stat().st_size for f in p.rglob(padrao) if f.is_file())


# ------------------------------------------------------------------ benchmark
def benchmark(csv: Path, stem: str) -> pd.DataFrame:
    """Compara tamanho e tempo de leitura (contagem + agregação por UF) CSV x Parquet."""
    con = duckdb.connect()
    src = ler_csv_sql(csv, cfg.COLS_ESTABELECIMENTOS)
    parquet_glob = f"{PQ_ESTAB}/**/{stem}_*.parquet"
    # para comparação justa, o CSV é filtrado pelo mesmo recorte
    q_csv = (f"SELECT uf, count(*) n FROM {src} WHERE substr(data_inicio_atividade,1,4) "
             f"BETWEEN '{cfg.ANO_INICIO_MIN}' AND '{cfg.ANO_INICIO_MAX}' GROUP BY uf")
    q_pq = f"SELECT uf, count(*) n FROM read_parquet('{parquet_glob}', hive_partitioning=true) GROUP BY uf"
    res = []
    for formato, q, tam in [("CSV (latin-1, ';')", q_csv, csv.stat().st_size),
                            ("Parquet (zstd, particionado)", q_pq,
                             sum(f.stat().st_size for f in PQ_ESTAB.rglob(f"{stem}_*.parquet")))]:
        tempos = []
        for _ in range(3):
            t0 = time.perf_counter(); con.execute(q).fetchall(); tempos.append(time.perf_counter() - t0)
        res.append({"formato": formato, "arquivo_base": stem, "tamanho_mb": round(tam / 1e6, 1),
                    "tempo_leitura_agg_s": round(min(tempos), 3)})
    df = pd.DataFrame(res)
    df["reducao_tamanho_pct"] = (1 - df.tamanho_mb / df.tamanho_mb.iloc[0]).mul(100).round(1)
    df["speedup_leitura_x"] = (df.tempo_leitura_agg_s.iloc[0] / df.tempo_leitura_agg_s).round(1)
    return df


# ------------------------------------------------------------------ principal
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--competencia", default=cfg.COMPETENCIA, help="pasta AAAA-MM (padrão: %(default)s)")
    ap.add_argument("--amostra", action="store_true", help="baixa apenas o arquivo de índice 1 de cada tipo")
    ap.add_argument("--apagar-zips", action="store_true", help="apaga os ZIPs após converter (economiza disco)")
    a = ap.parse_args()

    cfg.BRONZE.mkdir(parents=True, exist_ok=True)
    remoto = listar_remoto(a.competencia)
    indices = [1] if a.amostra else range(cfg.N_ARQUIVOS)
    alvo = [f"Estabelecimentos{i}.zip" for i in indices] + [f"Empresas{i}.zip" for i in indices]
    alvo += [f"{d}.zip" for d in cfg.DOMINIOS]
    faltam = [n for n in alvo if n not in remoto]
    if faltam:
        raise SystemExit(f"Arquivos ausentes na fonte (mudança de layout?): {faltam}")

    # reinicia as saídas para reprodutibilidade (evita duplicar partições em re-execuções)
    import shutil
    for p in (PQ_ESTAB, PQ_EMP, PQ_DOM):
        shutil.rmtree(p, ignore_errors=True)

    con = duckdb.connect()
    con.execute("PRAGMA threads=4")
    meta, stem_bench, csv_bench = [], None, None
    for nome in alvo:
        print(f"\n== {nome}")
        stem = nome[:-4]
        zp = baixar(nome, remoto[nome], a.competencia)
        t0 = time.perf_counter()
        csv = extrair(zp)
        csv_bytes = csv.stat().st_size
        if stem.startswith("Estabelecimentos"):
            cols = cfg.COLS_ESTABELECIMENTOS
            lidas, gravadas = converter_estabelecimentos(con, csv, stem)
            destino_bytes = sum(f.stat().st_size for f in PQ_ESTAB.rglob(f"{stem}_*.parquet"))
            if stem_bench is None:             # guarda o 1º CSV para o benchmark
                stem_bench = stem
                csv_bench = TMP / f"bench_{stem}.csv"
                csv.replace(csv_bench)
                csv = csv_bench
        elif stem.startswith("Empresas"):
            cols = cfg.COLS_EMPRESAS
            destino = PQ_EMP / f"{stem}.parquet"
            lidas, gravadas = converter_simples(con, csv, cols, destino)
            destino_bytes = destino.stat().st_size
        else:
            cols = cfg.COLS_DOMINIO
            destino = PQ_DOM / f"{stem.lower()}.parquet"
            lidas, gravadas = converter_simples(con, csv, cols, destino)
            destino_bytes = destino.stat().st_size
        meta.append({
            "arquivo": nome,
            "url": f"{cfg.RFB_HOST}/index.php/s/{cfg.RFB_TOKEN}/download?path=%2F{a.competencia}&files={nome}",
            "competencia": a.competencia, "data_download": datetime.now().isoformat(timespec="seconds"),
            "bytes_zip": remoto[nome], "bytes_csv": csv_bytes, "bytes_parquet": destino_bytes,
            "linhas_lidas": lidas, "linhas_gravadas_recorte": gravadas, "colunas": len(cols),
            "segundos_conversao": round(time.perf_counter() - t0, 1),
        })
        print(f"  linhas lidas={lidas:,}  gravadas={gravadas:,}  parquet={destino_bytes/1e6:.1f} MB")
        if csv.exists() and csv != csv_bench:
            csv.unlink()
        if a.apagar_zips:
            zp.unlink()

    m = pd.DataFrame(meta)
    m.to_csv(cfg.BRONZE / "metadados_coleta.csv", index=False)
    resumo = {"arquivos": len(m), "linhas_lidas": int(m.linhas_lidas.sum()),
              "linhas_gravadas": int(m.linhas_gravadas_recorte.sum()),
              "gb_zip": round(m.bytes_zip.sum() / 1e9, 2), "gb_csv": round(m.bytes_csv.sum() / 1e9, 2),
              "gb_parquet": round(m.bytes_parquet.sum() / 1e9, 2)}
    pd.Series(resumo).to_json(cfg.BRONZE / "metadados_resumo.json")
    print("\nResumo:", resumo)

    if csv_bench is not None:
        print("\nBenchmark CSV x Parquet ...")
        b = benchmark(csv_bench, stem_bench)
        b.to_csv(cfg.BRONZE / "benchmark_csv_parquet.csv", index=False)
        print(b.to_string(index=False))
        csv_bench.unlink(missing_ok=True)
    shutil.rmtree(TMP, ignore_errors=True)


if __name__ == "__main__":
    main()
