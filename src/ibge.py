"""Segunda fonte: IBGE (municípios + população) e malha de UFs para o mapa coroplético.

Gera em data/bronze/ibge/:
  municipios.parquet  (id IBGE, nome, UF, região, microrregiões etc.)  <- API Localidades
  populacao.parquet   (cod_municipio, ano, populacao)                  <- SIDRA: tabela 6579 (estimativas)
                                                                          e 4709 (Censo 2022)
  malha_uf.geojson    (contorno das UFs)                               <- API Malhas v3
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config as cfg  # noqa: E402

OUT = cfg.BRONZE / "ibge"


def _get(url: str, tentativas: int = 5, **kw):
    for t in range(1, tentativas + 1):
        try:
            r = requests.get(url, timeout=120, **kw)
            r.raise_for_status()
            return r
        except Exception as e:  # noqa: BLE001
            print(f"  [falha {t}/{tentativas}] {e}")
            time.sleep(2 ** t)
    raise RuntimeError(f"falha ao obter {url}")


def municipios() -> pd.DataFrame:
    r = _get("https://servicodados.ibge.gov.br/api/v1/localidades/municipios?view=nivelado")
    df = pd.DataFrame(r.json())
    df = df.rename(columns={"municipio-id": "cod_municipio", "municipio-nome": "nome_municipio",
                            "UF-id": "cod_uf", "UF-sigla": "uf", "UF-nome": "nome_uf",
                            "regiao-sigla": "regiao_sigla", "regiao-nome": "regiao"})
    return df[["cod_municipio", "nome_municipio", "cod_uf", "uf", "nome_uf", "regiao_sigla", "regiao"]]


def populacao(anos: range) -> pd.DataFrame:
    partes = []
    for ano in anos:
        # 2022 é ano de Censo: a tabela 6579 não traz estimativa; usa-se a 4709 (variável 93)
        url = (f"https://apisidra.ibge.gov.br/values/t/4709/n6/all/v/93/p/{ano}" if ano == 2022
               else f"https://apisidra.ibge.gov.br/values/t/6579/n6/all/v/9324/p/{ano}")
        d = _get(url).json()[1:]
        if not d:   # IBGE não publicou estimativa neste ano (ex.: 2023)
            print(f"  população {ano}: sem dados na fonte -> será interpolada")
            continue
        df = pd.DataFrame(d)[["D1C", "V"]].rename(columns={"D1C": "cod_municipio", "V": "populacao"})
        df["ano"] = ano
        df["fonte_populacao"] = "Censo 2022" if ano == 2022 else "Estimativa IBGE"
        partes.append(df)
        print(f"  população {ano}: {len(df)} municípios")
    out = pd.concat(partes, ignore_index=True)
    out["populacao"] = pd.to_numeric(out["populacao"], errors="coerce")
    # anos sem publicação: interpolação linear por município entre os anos vizinhos
    grade = pd.MultiIndex.from_product([out.cod_municipio.unique(), list(anos)], names=["cod_municipio", "ano"])
    out = out.set_index(["cod_municipio", "ano"]).reindex(grade).reset_index()
    out["fonte_populacao"] = out["fonte_populacao"].fillna("Interpolação linear")
    out["populacao"] = (out.sort_values("ano").groupby("cod_municipio")["populacao"]
                        .transform(lambda s: s.interpolate(limit_direction="both")))
    return out


def malha_uf() -> dict:
    url = ("https://servicodados.ibge.gov.br/api/v3/malhas/paises/BR"
           "?formato=application/vnd.geo+json&qualidade=minima&intrarregiao=UF")
    return _get(url).json()


def main() -> None:
    import json
    OUT.mkdir(parents=True, exist_ok=True)
    print("Municípios ...")
    mun = municipios(); mun.to_parquet(OUT / "municipios.parquet", index=False)
    print(f"  {len(mun)} municípios")
    print("População ...")
    pop = populacao(range(cfg.ANO_INICIO_MIN, cfg.ANO_INICIO_MAX + 1))
    pop.to_parquet(OUT / "populacao.parquet", index=False)
    print("Malha das UFs ...")
    with open(OUT / "malha_uf.geojson", "w") as f:
        json.dump(malha_uf(), f)
    print("ok ->", OUT)


if __name__ == "__main__":
    main()
