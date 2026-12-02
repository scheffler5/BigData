"""Testa a conexão com o MongoDB Atlas sem alterar dados nem exibir credenciais."""
import re, sys, time
from pathlib import Path
from dotenv import dotenv_values
from pymongo import MongoClient

env = dotenv_values(Path(__file__).resolve().parents[1] / ".env")
try:
    cli = MongoClient(env["MONGODB_URI_CARGA"], serverSelectionTimeoutMS=15000)
    t = time.perf_counter(); cli.admin.command("ping"); ms = (time.perf_counter() - t) * 1000
    print(f"conexão OK | primeiro ping {ms:.0f} ms | MongoDB {cli.server_info()['version']}")
    print("bancos visíveis:", cli.list_database_names())
    info = cli.admin.command("connectionStatus", showPrivileges=False)["authInfo"]
    print("papéis do usuário:", [f"{r['role']}@{r['db']}" for r in info["authenticatedUserRoles"]])
    st = cli[env.get("MONGODB_DB") or "dw_cnpj"].command("dbStats")
    print(f"dw_cnpj: {st['collections']} coleções, {(st['dataSize'] + st['indexSize']) / 1e6:.1f} MB (dados + índices)")
except Exception as e:  # nunca ecoa a URI
    sys.exit("FALHOU: " + re.sub(r"mongodb(\+srv)?://\S+", "<uri>", str(e))[:600])
