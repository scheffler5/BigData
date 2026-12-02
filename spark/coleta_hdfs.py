"""Coleta (Parte 1 adaptada): baixa os ZIPs oficiais da Receita e grava a camada BRONZE bruta no HDFS.

Roda dentro do contêiner `spark` (só biblioteca padrão + CLI do Hadoop). Idempotente e com retomada.

  /datalake/bronze/raw/competencia=AAAA-MM/<arquivo>.zip      <- arquivos originais, intactos
  /datalake/bronze/_staging_csv/<arquivo>.csv                 <- CSV extraído em streaming (temporário p/ o job Spark)
  /datalake/bronze/_metadados/coleta_hdfs.csv                 <- metadados da coleta

Uso: python3 coleta_hdfs.py [--competencia 2026-10] [--so Estabelecimentos9,Empresas9] [--manter-csv]
"""
import argparse, base64, csv, io, os, re, subprocess, sys, time, urllib.request, urllib.error
from datetime import datetime

HOST = "https://arquivos.receitafederal.gov.br"
TOKEN = "YggdBLfdninEJX9"                      # token público do compartilhamento da Receita
WEBDAV = f"{HOST}/public.php/webdav"
AUTH = "Basic " + base64.b64encode(f"{TOKEN}:".encode()).decode()
LOCAL = "/data/landing/zips"
N = 10
DOMINIOS = ["Cnaes", "Motivos", "Municipios", "Naturezas", "Paises", "Qualificacoes"]


def run(cmd, **kw):
    return subprocess.run(cmd, shell=True, check=True, text=True, capture_output=True, **kw).stdout


def listar(comp):
    req = urllib.request.Request(f"{WEBDAV}/{comp}/", method="PROPFIND", headers={"Depth": "1", "Authorization": AUTH})
    x = urllib.request.urlopen(req, timeout=60).read().decode()
    out = {}
    for r in re.findall(r"<d:response>.*?</d:response>", x, re.S):
        h = re.search(r"<d:href>([^<]*)", r).group(1); t = re.search(r"getcontentlength>(\d+)", r)
        if h.endswith(".zip") and t:
            out[h.rsplit("/", 1)[-1]] = int(t.group(1))
    if not out:
        sys.exit(f"nenhum ZIP em {comp}")
    return out


def hdfs_size(path):
    p = subprocess.run(f"hdfs dfs -stat %b {path}", shell=True, text=True, capture_output=True)
    return int(p.stdout.strip()) if p.returncode == 0 and p.stdout.strip().isdigit() else None


def baixar(nome, tam, comp, tentativas=8):
    os.makedirs(LOCAL, exist_ok=True)
    dest, part = f"{LOCAL}/{nome}", f"{LOCAL}/{nome}.part"
    if os.path.exists(dest) and os.path.getsize(dest) == tam:     # ZIP já presente (ex.: copiado de outra máquina)
        print("  [ok] ZIP já presente no disco local", flush=True); return dest
    for t in range(1, tentativas + 1):
        try:
            ja = os.path.getsize(part) if os.path.exists(part) else 0
            hdr = {"Authorization": AUTH, **({"Range": f"bytes={ja}-"} if ja else {})}
            try:
                r = urllib.request.urlopen(urllib.request.Request(f"{WEBDAV}/{comp}/{nome}", headers=hdr), timeout=120)
            except urllib.error.HTTPError as e:
                if e.code == 416: ja = tam; r = None
                else: raise
            if r is not None:
                if r.status == 200: ja = 0
                with open(part, "ab" if ja else "wb") as f:
                    while b := r.read(1 << 20): f.write(b)
            if os.path.getsize(part) != tam: raise IOError(f"tamanho {os.path.getsize(part)} != {tam}")
            os.rename(part, dest); return dest
        except Exception as e:  # noqa: BLE001
            esp = min(60, 2 ** t); print(f"  [falha {t}/{tentativas}] {nome}: {e} -> {esp}s", flush=True); time.sleep(esp)
    sys.exit(f"falha definitiva em {nome}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--competencia", default="2026-10"); ap.add_argument("--so", default="")
    ap.add_argument("--manter-csv", action="store_true")
    a = ap.parse_args()
    remoto = listar(a.competencia)
    alvo = [f"Estabelecimentos{i}.zip" for i in range(N)] + [f"Empresas{i}.zip" for i in range(N)] + [f"{d}.zip" for d in DOMINIOS]
    if a.so: alvo = [n for n in alvo if n[:-4] in a.so.split(",")]
    falt = [n for n in alvo if n not in remoto]
    if falt: sys.exit(f"ausentes na fonte (mudança de layout?): {falt}")
    run("hdfs dfsadmin -safemode wait")                 # espera o HDFS ficar disponível após (re)início
    raw, stg = f"/datalake/bronze/raw/competencia={a.competencia}", "/datalake/bronze/_staging_csv"
    run(f"hdfs dfs -mkdir -p {raw} {stg} /datalake/bronze/_metadados")
    meta = []
    for nome in alvo:
        stem = nome[:-4]; t0 = time.time(); print(f"== {nome}", flush=True)
        if hdfs_size(f"{raw}/{nome}") == remoto[nome]:
            print("  [ok] ZIP já está no HDFS", flush=True)
        else:
            z = baixar(nome, remoto[nome], a.competencia)
            run(f"hdfs dfs -put -f {z} {raw}/{nome}"); os.remove(z)
        if hdfs_size(f"{stg}/{stem}.csv") is None:       # extrai: ZIP(HDFS) -> disco temporário -> unzip em streaming -> CSV(HDFS)
            run(f"bash -c 'set -o pipefail; hdfs dfs -get {raw}/{nome} /data/landing/{nome} && unzip -p /data/landing/{nome} | hdfs dfs -put -f - {stg}/{stem}.csv; rc=$?; rm -f /data/landing/{nome}; exit $rc'")
        meta.append({"arquivo": nome, "url": f"{HOST}/index.php/s/{TOKEN}/download?path=%2F{a.competencia}&files={nome}",
                     "competencia": a.competencia, "data_download": datetime.now().isoformat(timespec="seconds"),
                     "bytes_zip": remoto[nome], "bytes_csv": hdfs_size(f"{stg}/{stem}.csv"),
                     "caminho_hdfs_zip": f"{raw}/{nome}", "segundos": round(time.time() - t0, 1)})
        print(f"  zip={remoto[nome]/1e6:.0f} MB csv={meta[-1]['bytes_csv']/1e6:.0f} MB em {meta[-1]['segundos']}s", flush=True)
    buf = io.StringIO(); w = csv.DictWriter(buf, fieldnames=list(meta[0])); w.writeheader(); w.writerows(meta)
    open("/tmp/coleta_hdfs.csv", "w").write(buf.getvalue())
    run("hdfs dfs -put -f /tmp/coleta_hdfs.csv /datalake/bronze/_metadados/coleta_hdfs.csv"); print("FIM", flush=True)


if __name__ == "__main__":
    main()
