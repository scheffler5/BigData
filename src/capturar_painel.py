"""Tira capturas de tela do painel publicado (somente leitura) com o Chrome do computador, em modo invisível.
   python src/capturar_painel.py URL      -> reports/capturas/*.png"""
import sys, signal
from pathlib import Path
from playwright.sync_api import sync_playwright, TimeoutError as PWTimeout

URL = sys.argv[1]; OUT = Path(__file__).resolve().parents[1] / "reports/capturas"; OUT.mkdir(parents=True, exist_ok=True)
signal.alarm(420)                                     # nunca fica preso: encerra em 7 minutos
log = lambda *a: print(*a, flush=True)

def esperar_graficos(ctx, minimo, espera=60000):
    try: ctx.wait_for_function(f"document.querySelectorAll('.js-plotly-plot').length >= {minimo}", timeout=espera)
    except PWTimeout: log("  (aviso) menos gráficos que o esperado após", espera // 1000, "s")
    ctx.wait_for_timeout(2500)

with sync_playwright() as p:
    nav = p.chromium.launch(channel="chrome", headless=True)
    pg = nav.new_page(viewport={"width": 1500, "height": 1500}, locale="pt-BR")
    pg.goto(URL, wait_until="domcontentloaded", timeout=90000)
    for btn in ["Yes, get this app back up!", "Yes, get this app back up"]:     # app dormindo
        try: pg.get_by_role("button", name=btn).click(timeout=4000); log("acordando o app..."); pg.wait_for_timeout(45000)
        except Exception: pass
    app = pg
    for f in pg.frames:
        if "streamlit" in f.url and f != pg.main_frame: app = f
    app.wait_for_selector('[data-testid="stMetric"]', timeout=120000); log("app carregado")
    esperar_graficos(app, 1)
    app.screenshot if False else None
    def foto(nome): pg.screenshot(path=str(OUT / f"{nome}.png")); log("capturado:", nome)
    foto("1_visao_geral_supabase")
    # --- fonte Atlas
    try:
        app.get_by_text("MongoDB Atlas", exact=True).first.click(); app.wait_for_timeout(4000); esperar_graficos(app, 1); foto("3_visao_geral_atlas")
    except Exception as e: log("troca para Atlas falhou:", type(e).__name__, str(e)[:100])
    # --- volta ao Supabase e confere as duas fontes
    try:
        app.get_by_text("Supabase (PostgreSQL)", exact=True).first.click(); app.wait_for_timeout(4000); esperar_graficos(app, 1)
        app.get_by_text("Conferir que as duas fontes dão o mesmo número").click(); app.get_by_role("button", name="Comparar Supabase × Atlas neste filtro").click()
        app.wait_for_selector('[data-testid="stAlert"], [data-testid="stException"]', timeout=90000); app.wait_for_timeout(4000); foto("2_conferencia_supabase_atlas")
        log("resultado da conferência:", app.locator('[data-testid="stAlert"]').first.inner_text()[:120].replace("\n", " "))
    except Exception as e: log("conferência falhou:", type(e).__name__, str(e)[:100])
    # --- análises e desempenho (na fonte atual)
    for nome, aba, graficos in [("4_analises_mapa", "Análises", 3), ("5_desempenho", "Desempenho", 3)]:
        try:
            app.get_by_role("tab", name=aba).click(); app.wait_for_timeout(3000); esperar_graficos(app, graficos); pg.set_viewport_size({"width": 1500, "height": 2300}); pg.wait_for_timeout(1500); foto(nome); pg.set_viewport_size({"width": 1500, "height": 1500})
        except Exception as e: log(nome, "falhou:", type(e).__name__, str(e)[:100])
    nav.close()
log("fim")
