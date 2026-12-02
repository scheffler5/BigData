"""Assistente: grava MONGODB_URI_PAINEL (usuário SOMENTE LEITURA do Atlas) no .env e testa a conexão.
Você digita só o usuário e a SENHA (não aparece na tela).   python3 mongodb/configurar_leitura.py"""
import getpass, re, sys
from pathlib import Path
from urllib.parse import quote_plus
from dotenv import dotenv_values, set_key
from pymongo import MongoClient

ENV = Path(__file__).resolve().parents[1] / ".env"
atual = dotenv_values(ENV).get("MONGODB_URI_CARGA", "")
host = re.search(r"@([^/?\s]+)", atual).group(1) if atual else input("Host do cluster (ex.: cluster0.abc123.mongodb.net): ").strip()
usuario = input("Usuário somente leitura do Atlas [user1]: ").strip() or "user1"
senha = getpass.getpass(f"Senha de '{usuario}' (não aparece enquanto digita): ")
uri = f"mongodb+srv://{quote_plus(usuario)}:{quote_plus(senha)}@{host}"
try:
    db = MongoClient(uri, serverSelectionTimeoutMS=15000)["dw_cnpj"]
    n = db["estabelecimentos"].estimated_document_count()
    try: db["estabelecimentos"].insert_one({"_teste": 1}); escreveu = True
    except Exception: escreveu = False
    if escreveu: db["estabelecimentos"].delete_one({"_teste": 1}); sys.exit("ERRO DE SEGURANÇA: esse usuário TEM permissão de escrita. Use um usuário somente leitura.")
    set_key(str(ENV), "MONGODB_URI_PAINEL", uri, quote_mode="always"); ENV.chmod(0o600)
    print(f"\nPRONTO! Conectado como '{usuario}' (somente leitura): {n:,} documentos em estabelecimentos. O .env foi atualizado.")
except SystemExit: raise
except Exception as e:
    print("\nFALHOU:", re.sub(r"mongodb(\+srv)?://\S+", "<conexão>", str(e))[:200], "\nConfira o usuário e a senha no Atlas (Database Access).")
