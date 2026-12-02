"""Configuração central do projeto: fonte, recorte e layout dos arquivos do CNPJ."""
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
BRONZE = RAIZ / "data" / "bronze"
SILVER = RAIZ / "data" / "silver"
GOLD = RAIZ / "data" / "gold"
DOCS = RAIZ / "docs"
REPORTS = RAIZ / "reports"

# ---------------------------------------------------------------- fonte oficial
# Conjunto no portal: https://dados.gov.br/dados/conjuntos-dados/cadastro-nacional-da-pessoa-juridica---cnpj
# Os arquivos ficam num Nextcloud da Receita Federal (compartilhamento público, acesso via WebDAV).
RFB_HOST = "https://arquivos.receitafederal.gov.br"
RFB_TOKEN = "YggdBLfdninEJX9"          # token do compartilhamento público
RFB_WEBDAV = f"{RFB_HOST}/public.php/webdav"
LICENCA = "Dados abertos (Decreto 8.777/2016); Open Database License (ODbL) conforme dados.gov.br"

# Competência (pasta AAAA-MM) usada como "fotografia" do cadastro.
COMPETENCIA = "2026-10"

# ---------------------------------------------------------------- recorte
ANO_INICIO_MIN = 2015      # abertura de estabelecimentos de 2015 ...
ANO_INICIO_MAX = 2025      # ... a 2025 (11 anos completos -> análise temporal)
N_ARQUIVOS = 10            # Estabelecimentos0..9 e Empresas0..9

DOMINIOS = ["Cnaes", "Motivos", "Municipios", "Naturezas", "Paises", "Qualificacoes"]

# ---------------------------------------------------------------- layout (sem cabeçalho, ';', latin-1)
COLS_ESTABELECIMENTOS = [
    "cnpj_basico", "cnpj_ordem", "cnpj_dv", "identificador_matriz_filial", "nome_fantasia",
    "situacao_cadastral", "data_situacao_cadastral", "motivo_situacao_cadastral",
    "nome_cidade_exterior", "pais", "data_inicio_atividade", "cnae_fiscal_principal",
    "cnae_fiscal_secundaria", "tipo_logradouro", "logradouro", "numero", "complemento",
    "bairro", "cep", "uf", "municipio", "ddd1", "telefone1", "ddd2", "telefone2",
    "ddd_fax", "fax", "correio_eletronico", "situacao_especial", "data_situacao_especial",
]
COLS_EMPRESAS = [
    "cnpj_basico", "razao_social", "natureza_juridica", "qualificacao_responsavel",
    "capital_social", "porte", "ente_federativo_responsavel",
]
COLS_DOMINIO = ["codigo", "descricao"]
