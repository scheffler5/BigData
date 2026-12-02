"""Assistente: descobre o endereço (pooler) do seu projeto Supabase e grava SUPABASE_DB_URL no .env.
Você só digita a SENHA DO BANCO (ela não aparece na tela e não é enviada a ninguém além do Supabase).

  python3 supabase/configurar.py
"""
import getpass, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote
import psycopg
from dotenv import set_key

REF = "qdmnntntudlyvddxsyjw"            # identificador do projeto (parte da URL do seu painel Supabase)
REGIOES = ["us-east-1", "us-east-2", "us-west-1", "us-west-2", "ca-central-1", "sa-east-1", "eu-west-1", "eu-west-2", "eu-west-3",
           "eu-central-1", "eu-central-2", "eu-north-1", "ap-south-1", "ap-southeast-1", "ap-southeast-2", "ap-northeast-1", "ap-northeast-2"]
ENV = Path(__file__).resolve().parents[1] / ".env"

def tentar(args):
    host, senha = args
    try:
        with psycopg.connect(host=host, port=5432, dbname="postgres", user=f"postgres.{REF}", password=senha, connect_timeout=8):
            return host, "ok"
    except psycopg.OperationalError as e:
        m = str(e).lower()
        if "password authentication failed" in m: return host, "senha"
        if "tenant or user not found" in m: return host, "regiao"
        return host, "outro"
    except Exception:
        return host, "outro"

print("Projeto Supabase:", REF)
senha = getpass.getpass("Digite a SENHA DO BANCO (não aparece enquanto digita) e aperte Enter: ")
if not senha: sys.exit("senha vazia")
hosts = [f"aws-{n}-{r}.pooler.supabase.com" for r in REGIOES for n in (0, 1)]
print(f"Procurando o servidor do seu projeto entre {len(hosts)} endereços (alguns segundos)...")
with ThreadPoolExecutor(12) as ex: res = list(ex.map(tentar, [(h, senha) for h in hosts]))
ok = [h for h, s in res if s == "ok"]; senha_errada = [h for h, s in res if s == "senha"]
if ok:
    url = f"postgresql://postgres.{REF}:{quote(senha, safe='')}@{ok[0]}:5432/postgres"
    set_key(str(ENV), "SUPABASE_DB_URL", url, quote_mode="always"); ENV.chmod(0o600)
    print(f"\nPRONTO! Conectado em {ok[0]}. O .env foi atualizado.")
elif senha_errada:
    print(f"\nO servidor foi achado ({senha_errada[0]}), mas a SENHA está errada. No Supabase: Project Settings > Database > Reset database password,")
    print("use uma senha só com letras e números e rode este comando de novo.")
else:
    print("\nNão consegui conectar. Possíveis causas: projeto ainda sendo criado, projeto pausado, ou sem internet. Abra o painel do Supabase,")
    print("espere o projeto ficar ativo e tente de novo.")
