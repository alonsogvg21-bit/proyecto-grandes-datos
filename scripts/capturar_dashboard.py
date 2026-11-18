"""Capturas del dashboard de Streamlit con Playwright (el dashboard debe estar corriendo en localhost:8501).
    .venv\\Scripts\\streamlit run dashboard\\app.py --server.headless true
    .venv\\Scripts\\python scripts\\capturar_dashboard.py
"""
from pathlib import Path

from playwright.sync_api import sync_playwright

CAP = Path(__file__).resolve().parent.parent / "figuras" / "capturas"
URL = "http://localhost:8501"


def esperar(pg):
    pg.wait_for_load_state("networkidle")
    pg.wait_for_timeout(2500)


with sync_playwright() as p:
    b = p.chromium.launch()
    pg = b.new_page(viewport={"width": 1400, "height": 1650})
    pg.goto(URL, timeout=60000)
    pg.get_by_text("Indicadores principales").wait_for(timeout=60000)
    esperar(pg)
    pg.screenshot(path=str(CAP / "07-01-dashboard-kpi.png"), full_page=True)
    for pestaña, nombre in [("Comparación de modelos", "07-02-dashboard-modelos"),
                            ("Error por subgrupo", "07-03-dashboard-sesgo"),
                            ("Estimar tiempo de respuesta", "07-04-dashboard-formulario")]:
        pg.get_by_role("tab", name=pestaña).click()
        esperar(pg)
        pg.screenshot(path=str(CAP / f"{nombre}.png"), full_page=True)
    # Formulario con otras condiciones: zona rural, niebla, hielo, 8 h, prioridad alta
    # se abre cada lista (input con rol combobox) y se elige la opción
    for etiqueta, opcion in [("Zona", "Rural"), ("Clima", "Niebla"), ("Superficie", "Hielo")]:
        caja = [e for e in pg.get_by_label(etiqueta).all() if e.get_attribute("role") == "combobox"][0]
        caja.click()
        pg.get_by_role("option", name=opcion, exact=True).click()
        pg.wait_for_timeout(1500)
    esperar(pg)
    pg.screenshot(path=str(CAP / "07-05-dashboard-formulario-rural.png"), full_page=True)
    b.close()
print("capturas del dashboard listas")
