"""Capturas del procedimiento para el reporte (se ejecuta en Windows con el venv).

  web     <nombre> <url> [--alto 900] [--completa]   captura de una interfaz web (Spark, HDFS, Streamlit)
  consola <nombre> <archivo_log> [--titulo T] [--lineas N] [--filtro REGEX]
          convierte en imagen la salida REAL de un comando guardada en un log (no se edita el texto)
  cmd     <nombre> "<comando bash>" [--titulo T]
          ejecuta el comando, guarda su salida en resultados/logs/<nombre>.log y la convierte en imagen

Las imágenes quedan en figuras/capturas/<nombre>.png
"""
import argparse
import html
import os
import re
import subprocess
from datetime import datetime
from pathlib import Path

from playwright.sync_api import sync_playwright

RAIZ = Path(__file__).resolve().parent.parent
CAP = RAIZ / "figuras" / "capturas"
LOGS = RAIZ / "resultados" / "logs"
BASH = r"C:\Program Files\Git\bin\bash.exe"


def html_consola(titulo, texto):
    return f"""<html><head><meta charset="utf-8"><style>
body{{margin:0;background:#1e1e1e;font-family:Consolas,'Courier New',monospace}}
.bar{{background:#323233;color:#ccc;padding:6px 12px;font:13px Segoe UI,Arial}}
pre{{margin:0;padding:12px 14px;color:#d4d4d4;font-size:13px;line-height:1.35;white-space:pre-wrap;word-break:break-all}}
</style></head><body><div class="bar">{html.escape(titulo)}</div><pre>{html.escape(texto)}</pre></body></html>"""


def render_consola(nombre, titulo, texto):
    CAP.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        b = p.chromium.launch()
        pg = b.new_page(viewport={"width": 1100, "height": 200})
        pg.set_content(html_consola(titulo, texto))
        pg.screenshot(path=str(CAP / f"{nombre}.png"), full_page=True)
        b.close()
    print("captura:", CAP / f"{nombre}.png")


def web(nombre, url, alto=900, completa=False, espera_ms=1500):
    CAP.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        b = p.chromium.launch()
        pg = b.new_page(viewport={"width": 1400, "height": alto})
        pg.goto(url, wait_until="networkidle", timeout=60000)
        pg.wait_for_timeout(espera_ms)
        pg.screenshot(path=str(CAP / f"{nombre}.png"), full_page=completa)
        b.close()
    print("captura:", CAP / f"{nombre}.png")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="modo", required=True)
    w = sub.add_parser("web"); w.add_argument("nombre"); w.add_argument("url")
    w.add_argument("--alto", type=int, default=900); w.add_argument("--completa", action="store_true")
    w.add_argument("--espera", type=int, default=1500)
    c = sub.add_parser("consola"); c.add_argument("nombre"); c.add_argument("log")
    c.add_argument("--titulo", default=None); c.add_argument("--lineas", type=int, default=60)
    c.add_argument("--filtro", default=None)
    k = sub.add_parser("cmd"); k.add_argument("nombre"); k.add_argument("comando"); k.add_argument("--titulo", default=None)
    a = ap.parse_args()

    if a.modo == "web":
        web(a.nombre, a.url, a.alto, a.completa, a.espera)
    elif a.modo == "consola":
        lineas = Path(a.log).read_text(encoding="utf-8", errors="replace").splitlines()
        if a.filtro:
            lineas = [l for l in lineas if re.search(a.filtro, l)]
        render_consola(a.nombre, a.titulo or f"Salida de {Path(a.log).name}", "\n".join(lineas[-a.lineas:]))
    else:
        env = dict(os.environ, MSYS_NO_PATHCONV="1")
        r = subprocess.run([BASH, "-lc", f"cd /c/proyectos/proyecto-grandes-datos && {a.comando}"],
                           capture_output=True, text=True, encoding="utf-8", errors="replace", env=env)
        salida = f"$ {a.comando}\n{r.stdout}{r.stderr}".rstrip()
        LOGS.mkdir(parents=True, exist_ok=True)
        (LOGS / f"{a.nombre}.log").write_text(f"# {datetime.now():%Y-%m-%d %H:%M:%S}\n{salida}\n", encoding="utf-8")
        render_consola(a.nombre, a.titulo or "Git Bash - proyecto-grandes-datos", salida)


if __name__ == "__main__":
    main()
