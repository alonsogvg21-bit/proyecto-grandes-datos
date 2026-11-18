"""Resume resultados/memoria_docker.csv (muestras de docker stats cada ~2 s) en
resultados/memoria_resumen.csv: pico total y pico por contenedor para cada etiqueta (etapa).
Se ejecuta en Windows con el venv:  .venv\\Scripts\\python scripts\\resumen_memoria.py
"""
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parent.parent
m = pd.read_csv(RAIZ / "resultados" / "memoria_docker.csv")


def a_mib(v):
    v = str(v).strip()
    for suf, f in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("B", 1 / 2**20)):
        if v.endswith(suf):
            return float(v[: -len(suf)]) * f
    return float("nan")


m["usada_mib"] = m["mem_usada"].map(a_mib)
m["limite_gib"] = (m["mem_limite"].map(a_mib) / 1024).round(2)
filas = []
for (et, lim), g in m.groupby(["etiqueta", "limite_gib"]):
    tot = g.groupby("fecha")["usada_mib"].sum()
    fila = {"etiqueta": et, "limite_vm_gib": lim, "muestras": int(tot.size),
            "pico_total_gib": round(tot.max() / 1024, 3), "mediana_total_gib": round(tot.median() / 1024, 3),
            "pico_pct_del_limite": round(100 * tot.max() / 1024 / lim, 1)}
    for c, gc in g.groupby("contenedor"):
        fila[f"pico_{c}_mib"] = round(gc["usada_mib"].max(), 1)
    filas.append(fila)
r = pd.DataFrame(filas).sort_values(["limite_vm_gib", "etiqueta"])
r.to_csv(RAIZ / "resultados" / "memoria_resumen.csv", index=False)
print(r[["etiqueta", "limite_vm_gib", "muestras", "pico_total_gib", "pico_pct_del_limite"]].to_string(index=False))
