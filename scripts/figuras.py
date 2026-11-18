"""Gráficas del reporte (PNG en figuras/). Se ejecuta en Windows con el venv y SOLO lee archivos de
resultados/ generados por el pipeline; no calcula métricas nuevas.
    .venv\\Scripts\\python scripts\\figuras.py
Paleta: primeros 3 tonos categóricos de la paleta de referencia (validados juntos) + gris neutro.
"""
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

R = Path(__file__).resolve().parent.parent
RES, FIG = R / "resultados", R / "figuras"
FIG.mkdir(exist_ok=True)
AZUL, NARANJA, AQUA, GRIS = "#2a78d6", "#eb6834", "#1baf7a", "#9a9890"
TXT, TXT2, REJILLA = "#0b0b0b", "#52514e", "#e6e5e1"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": REJILLA, "axes.labelcolor": TXT2,
    "xtick.color": TXT2, "ytick.color": TXT2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": REJILLA, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.titleweight": "bold", "axes.titlesize": 11, "axes.titlecolor": TXT, "legend.frameon": False,
    "figure.dpi": 150, "savefig.bbox": "tight", "savefig.facecolor": "white"})
hechas = []


def guardar(fig, nombre):
    fig.savefig(FIG / f"{nombre}.png")
    plt.close(fig)
    hechas.append(nombre)
    print("figura:", nombre)


def etiquetas_barras(ax, barras, fmt="{:.2f}", dentro=False):
    for b in barras:
        v = b.get_width() if b.get_width() > b.get_height() and ax.get_xlim()[1] > 1 and b.get_y() != 0 else b.get_height()
        ax.annotate(fmt.format(b.get_height()), (b.get_x() + b.get_width() / 2, b.get_height()),
                    ha="center", va="bottom", fontsize=8, color=TXT2, xytext=(0, 2), textcoords="offset points")


def barh(ax, nombres, valores, color=AZUL, fmt="{:.2f}"):
    b = ax.barh(nombres, valores, color=color, height=0.6, edgecolor="white", linewidth=1)
    for r, v in zip(b, valores):
        ax.annotate(fmt.format(v), (v, r.get_y() + r.get_height() / 2), va="center", ha="left",
                    fontsize=8, color=TXT2, xytext=(3, 0), textcoords="offset points")
    ax.grid(axis="y", visible=False)
    return b


# 1. Tiempo por etapa del pipeline
def f_tiempos_etapas():
    t = pd.read_csv(RES / "tiempos_etapas.csv")
    t = t[~t["etapa"].str.contains("calentamiento|arranque")]
    t = t[t["script"].isin(["01_ingesta", "02_plata", "03_oro", "04_sql", "05_modelos", "06_streaming"])]
    t = t[~t["etapa"].str.startswith("parte_")]  # totales de 05 (se evita doble conteo)
    tot = t.groupby("script")["segundos"].sum()
    nombres = {"01_ingesta": "1 Ingesta (Bronce)", "02_plata": "2 Limpieza (Plata)", "03_oro": "3 Variables (Oro)",
               "04_sql": "4 Spark SQL", "05_modelos": "5 Modelos MLlib", "06_streaming": "6 Streaming (simulación)"}
    tot = tot.rename(index=nombres).sort_index()
    fig, ax = plt.subplots(figsize=(7, 3.2))
    barh(ax, tot.index[::-1], (tot / 60).values[::-1], fmt="{:.1f} min")
    ax.set_xlabel("minutos (suma de los pasos medidos de cada script)")
    ax.set_title("Tiempo de cada etapa del pipeline en el clúster")
    guardar(fig, "fig01_tiempos_etapas")


# 2. CSV vs Parquet
def f_csv_parquet():
    c = pd.read_csv(RES / "comparacion_csv_parquet.csv")
    fig, axs = plt.subplots(1, 2, figsize=(8, 2.8))
    etiquetas = ["CSV", "Parquet"]
    barh(axs[0], etiquetas[::-1], c["tamano_mb"].values[::-1], color=[NARANJA, AZUL][::-1], fmt="{:.2f} MB")
    axs[0].set_title("Tamaño en HDFS"); axs[0].set_xlabel("MB")
    barh(axs[1], etiquetas[::-1], c["agregado_1_columna_s_mediana"].values[::-1], color=[NARANJA, AZUL][::-1],
         fmt="{:.2f} s")
    axs[1].set_title("Promedio de 1 columna (mediana de 3)"); axs[1].set_xlabel("segundos")
    fig.tight_layout()
    guardar(fig, "fig02_csv_vs_parquet")


# 3. Tiempo por clima y zona (Q1)
def f_clima_zona():
    q = pd.read_csv(RES / "consultas_sql" / "q1_clima_zona.csv")
    climas = ["Clear", "Rain", "Fog", "Snow"]
    es = {"Clear": "Despejado", "Rain": "Lluvia", "Fog": "Niebla", "Snow": "Nieve"}
    zonas = [("Urban", "Urbana", AZUL), ("Suburban", "Suburbana", NARANJA), ("Rural", "Rural", AQUA)]
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    ancho = 0.26
    for i, (z, zn, col) in enumerate(zonas):
        d = q[q.zona == z].set_index("clima").reindex(climas)
        xs = [k + (i - 1) * ancho for k in range(len(climas))]
        b = ax.bar(xs, d["tiempo_medio_min"], ancho, color=col, label=zn, edgecolor="white", linewidth=1.5)
        for r, v in zip(b, d["tiempo_medio_min"]):
            ax.annotate(f"{v:.1f}", (r.get_x() + r.get_width() / 2, v), ha="center", va="bottom", fontsize=7.5,
                        color=TXT2, xytext=(0, 2), textcoords="offset points")
    ax.set_xticks(range(len(climas)), [es[c] for c in climas])
    ax.set_ylabel("minutos"); ax.legend(ncol=3, loc="upper left")
    ax.set_title("Tiempo medio de respuesta por clima y tipo de zona (Q1)")
    ax.set_ylim(0, q["tiempo_medio_min"].max() * 1.18)
    guardar(fig, "fig03_tiempo_clima_zona")


# 4. Superficie y franja (Q3, Q2)
def f_superficie_franja():
    q3 = pd.read_csv(RES / "consultas_sql" / "q3_superficie_via.csv")
    es = {"Icy": "Hielo", "Snowy": "Nieve", "Wet": "Mojada", "Dry": "Seca", "Standing Water": "Agua estancada"}
    q2 = pd.read_csv(RES / "consultas_sql" / "q2_franja_horaria.csv")
    q2["etq"] = q2["franja_horaria"] + q2["hora_pico"].map({1: " · pico", 0: ""})
    q2 = q2.sort_values("tiempo_medio_min")
    fig, axs = plt.subplots(1, 2, figsize=(9, 3.2))
    d = q3.sort_values("tiempo_medio_min")
    barh(axs[0], [es[x] for x in d["superficie"]], d["tiempo_medio_min"].values)
    axs[0].set_title("Por superficie de la vía (Q3)"); axs[0].set_xlabel("minutos")
    axs[0].set_xlim(0, d["tiempo_medio_min"].max() * 1.2)
    barh(axs[1], q2["etq"], q2["tiempo_medio_min"].values,
         color=[NARANJA if p == 1 else AZUL for p in q2["hora_pico"]])
    axs[1].set_title("Por franja horaria (Q2; naranja = hora pico)"); axs[1].set_xlabel("minutos")
    axs[1].set_xlim(0, q2["tiempo_medio_min"].max() * 1.2)
    fig.tight_layout()
    guardar(fig, "fig04_superficie_franja")


# 5. Congestión: dos medidas -> dos paneles (nunca doble eje)
def f_congestion():
    q = pd.read_csv(RES / "consultas_sql" / "q4_congestion.csv")
    et = q["rango_congestion"].str.slice(3)
    fig, axs = plt.subplots(1, 2, figsize=(9, 3))
    b = axs[0].bar(et, q["tasa_accidentes_pct"], color=AZUL, width=0.6)
    for r, v in zip(b, q["tasa_accidentes_pct"]):
        axs[0].annotate(f"{v:.2f} %", (r.get_x() + r.get_width() / 2, v), ha="center", va="bottom", fontsize=8,
                        color=TXT2, xytext=(0, 2), textcoords="offset points")
    axs[0].set_title("Tasa de accidentes"); axs[0].set_ylabel("% de registros"); axs[0].set_xlabel("índice de congestión")
    b = axs[1].bar(et, q["tiempo_medio_min"], color=NARANJA, width=0.6)
    for r, v in zip(b, q["tiempo_medio_min"]):
        axs[1].annotate(f"{v:.2f}", (r.get_x() + r.get_width() / 2, v), ha="center", va="bottom", fontsize=8,
                        color=TXT2, xytext=(0, 2), textcoords="offset points")
    axs[1].set_title("Tiempo medio de respuesta"); axs[1].set_ylabel("minutos"); axs[1].set_xlabel("índice de congestión")
    axs[1].set_ylim(0, q["tiempo_medio_min"].max() * 1.2)
    fig.suptitle("Efecto de la congestión (Q4)", fontweight="bold", color=TXT, fontsize=11)
    fig.tight_layout()
    guardar(fig, "fig05_congestion")


# 6. Optimizaciones antes/después
def f_optimizaciones():
    o = pd.read_csv(RES / "consultas_sql" / "optimizaciones.csv")
    filas = [("O2 cache", "sin_cache", "con_cache"), ("O3 join", "sort_merge_join", "broadcast_join"),
             ("O4 shuffle (sin AQE)", "200 particiones, AQE=no", "4 particiones, AQE=no")]
    fig, ax = plt.subplots(figsize=(7.5, 3.0))
    ys = range(len(filas))
    for i, (n, a, d) in enumerate(filas):
        va = o.loc[o.variante == a, "mediana_s"].iloc[0]; vd = o.loc[o.variante == d, "mediana_s"].iloc[0]
        ax.barh(i + 0.18, va, 0.34, color=GRIS, label="Antes" if i == 0 else None)
        ax.barh(i - 0.18, vd, 0.34, color=AZUL, label="Después" if i == 0 else None)
        ax.annotate(f"{va:.2f} s", (va, i + 0.18), va="center", fontsize=8, color=TXT2, xytext=(3, 0), textcoords="offset points")
        ax.annotate(f"{vd:.2f} s", (vd, i - 0.18), va="center", fontsize=8, color=TXT2, xytext=(3, 0), textcoords="offset points")
    ax.set_yticks(list(ys), [f[0] for f in filas]); ax.invert_yaxis(); ax.grid(axis="y", visible=False)
    ax.set_xlabel("segundos (mediana de 5)"); ax.legend(loc="lower right")
    ax.set_title("Optimizaciones de Spark SQL: antes y después")
    guardar(fig, "fig06_optimizaciones_sql")


# 7. Comparación de modelos (MAE)
def f_modelos():
    m = pd.read_csv(RES / "modelos" / "metricas_regresion.csv")
    exp = m.loc[m.modelo == "Expected como predicción", "mae"].iloc[0]
    d = m[m.version.isin(["con_expected", "sin_expected"])]
    nombres = {"LR": "Regresión lineal", "RF": "Random Forest", "GBT": "Gradient Boosted Trees"}
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    for i, tipo in enumerate(["LR", "RF", "GBT"]):
        con = d[(d.modelo == tipo) & (d.version == "con_expected")]["mae"].iloc[0]
        sin = d[(d.modelo == tipo) & (d.version == "sin_expected")]["mae"].iloc[0]
        ax.bar(i - 0.18, con, 0.34, color=AZUL, label="Con Expected" if i == 0 else None)
        ax.bar(i + 0.18, sin, 0.34, color=NARANJA, label="Sin Expected" if i == 0 else None)
        for x, v in [(i - 0.18, con), (i + 0.18, sin)]:
            ax.annotate(f"{v:.2f}", (x, v), ha="center", va="bottom", fontsize=8, color=TXT2, xytext=(0, 2),
                        textcoords="offset points")
    ax.bar(3, exp, 0.5, color=GRIS, label="Expected como predicción")
    ax.annotate(f"{exp:.2f}", (3, exp), ha="center", va="bottom", fontsize=8, color=TXT2, xytext=(0, 2),
                textcoords="offset points")
    ax.set_xticks(range(4), [nombres["LR"], nombres["RF"], "GBT", "Línea base\n(Expected)"])
    ax.set_ylabel("MAE en prueba (minutos)"); ax.legend(loc="upper left")
    ax.set_title("Error medio absoluto de los modelos de regresión (menor es mejor)")
    guardar(fig, "fig07_comparacion_modelos")


# 8. Importancia de variables
def f_importancia():
    i = pd.read_csv(RES / "modelos" / "importancia_variables_regresion.csv")
    fig, axs = plt.subplots(1, 2, figsize=(10, 3.6))
    for ax, (tipo, col) in zip(axs, [("RF", AZUL), ("GBT", NARANJA)]):
        d = i[(i.modelo == tipo) & (i.version == "sin_expected")].head(8).iloc[::-1]
        barh(ax, d["variable"], d["importancia"].values, color=col, fmt="{:.2f}")
        ax.set_title(f"{tipo} sin Expected: 8 variables más importantes"); ax.set_xlabel("importancia")
        ax.set_xlim(0, d["importancia"].max() * 1.2)
    fig.tight_layout()
    guardar(fig, "fig08_importancia_variables")


# 9. Sesgo por zona
def f_sesgo():
    s = pd.read_csv(RES / "modelos" / "sesgo_regresion.csv")
    s = s[(s.subgrupo == "Area_Type")]
    zonas = ["Urban", "Suburban", "Rural"]; es = {"Urban": "Urbana", "Suburban": "Suburbana", "Rural": "Rural"}
    fig, ax = plt.subplots(figsize=(7.5, 3.2))
    series = [(s.modelo.unique()[0], "mae_modelo_min", AZUL, "Modelo final (LR con Expected)"),
              (s.modelo.unique()[1], "mae_modelo_min", NARANJA, "LR sin Expected"),
              (s.modelo.unique()[0], "mae_expected_min", GRIS, "Expected como predicción")]
    for k, (mod, col, color, etq) in enumerate(series):
        d = s[s.modelo == mod].set_index("valor").reindex(zonas)
        xs = [j + (k - 1) * 0.26 for j in range(3)]
        b = ax.bar(xs, d[col], 0.26, color=color, label=etq, edgecolor="white", linewidth=1.5)
        for r, v in zip(b, d[col]):
            ax.annotate(f"{v:.2f}", (r.get_x() + r.get_width() / 2, v), ha="center", va="bottom", fontsize=7.5,
                        color=TXT2, xytext=(0, 2), textcoords="offset points")
    ax.set_xticks(range(3), [es[z] for z in zonas]); ax.set_ylabel("MAE en prueba (minutos)")
    ax.legend(loc="upper left"); ax.set_title("Error por tipo de zona (revisión de sesgo)")
    ax.set_ylim(0, s["mae_expected_min"].max() * 1.18)
    guardar(fig, "fig09_sesgo_zona")


# 10. Escalabilidad por núcleos / workers
def f_escalabilidad():
    p = RES / "escalabilidad" / "corridas.csv"
    if not p.exists():
        return
    c = pd.read_csv(p)
    c = c[(c.rep > 0) & (c.volumen == "v100")]
    if c.empty:
        return
    med = c.groupby("config")[["limpieza_s", "consulta_s", "entrenamiento_s", "total_s"]].median().reindex(["A", "B", "C", "D"]).dropna()
    etq = {"A": "A: 1 worker\n1 núcleo", "B": "B: 1 worker\n2 núcleos", "C": "C: 2 workers\n1+1 núcleos",
           "D": "D: 2 workers\n2+2 núcleos"}
    fig, axs = plt.subplots(1, 2, figsize=(10, 3.6))
    x = range(len(med)); base = [0] * len(med)
    for col, color, n in [("limpieza_s", AZUL, "Limpieza"), ("consulta_s", NARANJA, "Consulta"),
                          ("entrenamiento_s", AQUA, "Entrenamiento GBT")]:
        axs[0].bar(x, med[col], 0.55, bottom=base, color=color, label=n, edgecolor="white", linewidth=1.5)
        base = [b + v for b, v in zip(base, med[col])]
    for xi, v in zip(x, med["total_s"]):
        axs[0].annotate(f"{v:.1f} s", (xi, v), ha="center", va="bottom", fontsize=8, color=TXT2, xytext=(0, 2),
                        textcoords="offset points")
    axs[0].set_xticks(list(x), [etq[k] for k in med.index], fontsize=8)
    axs[0].set_ylabel("segundos (mediana de 3)")
    axs[0].legend(fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.2), ncol=3)
    axs[0].set_ylim(0, med["total_s"].max() * 1.15)
    axs[0].set_title("Tiempo total por configuración (100 %)")
    sp = med.loc["A", "total_s"] / med["total_s"]
    nuc = pd.Series({"A": 1, "B": 2, "C": 2, "D": 4}).reindex(med.index)
    axs[1].plot(nuc.values, nuc.values, color=GRIS, linewidth=1.5, linestyle="--", label="Ideal (lineal)")
    axs[1].plot(nuc.values, sp.values, color=AZUL, linewidth=2, marker="o", markersize=7, label="Medido")
    for k in med.index:
        dy = 6 if k in ("B",) else -12
        axs[1].annotate(f"{k}: {sp[k]:.2f}x", (nuc[k], sp[k]), fontsize=8, color=TXT2, xytext=(6, dy),
                        textcoords="offset points")
    axs[1].set_xlabel("núcleos asignados (spark.cores.max)"); axs[1].set_ylabel("speedup = T(A) / T(config)")
    axs[1].set_xticks([1, 2, 4]); axs[1].legend(fontsize=8, loc="upper left")
    axs[1].set_title("Speedup respecto a A")
    fig.tight_layout()
    guardar(fig, "fig10_escalabilidad_nucleos")


# 11. Escalabilidad por volumen
def f_volumen():
    p = RES / "escalabilidad" / "corridas.csv"
    if not p.exists():
        return
    c = pd.read_csv(p)
    c = c[c.rep > 0]
    cfg = c[c.volumen.isin(["v2x", "v5x"])]["config"].unique()
    if len(cfg) == 0:
        return
    cfg = "B" if "B" in cfg else cfg[0]
    d = c[c.config == cfg].groupby("volumen").agg(filas=("filas_entrada", "first"), total=("total_s", "median"),
                                                   lim=("limpieza_s", "median"), con=("consulta_s", "median"),
                                                   ent=("entrenamiento_s", "median")).sort_values("filas")
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    ax.plot(d["filas"] / 1000, d["total"], color=AZUL, linewidth=2, marker="o", markersize=7, label="Total")
    ax.plot(d["filas"] / 1000, d["ent"], color=AQUA, linewidth=2, marker="o", markersize=7, label="Entrenamiento GBT")
    ax.plot(d["filas"] / 1000, d["lim"], color=NARANJA, linewidth=2, marker="o", markersize=7, label="Limpieza")
    for f, v in zip(d["filas"] / 1000, d["total"]):
        if f >= 190:  # solo 100 %, 2x y 5x para no encimar etiquetas
            ax.annotate(f"{v:.0f} s", (f, v), fontsize=8, color=TXT2, xytext=(-8, 8), textcoords="offset points")
    dd = c[(c.config == "D") & (c.volumen == "v5x")]
    if len(dd):
        td = dd["total_s"].median(); fd = dd["filas_entrada"].iloc[0] / 1000
        ax.plot([fd], [td], marker="s", markersize=9, color="white", markeredgecolor=AZUL, markeredgewidth=2,
                linestyle="none", label="Total con D (2 workers, 4 núcleos)")
        ax.annotate(f"D: {td:.0f} s", (fd, td), fontsize=8, color=TXT2, xytext=(-40, -4), textcoords="offset points")
    ax.set_xlabel("miles de filas de entrada (2x y 5x = prueba de carga con datos replicados)")
    ax.set_ylabel("segundos (mediana de 3)"); ax.legend(loc="upper left")
    ax.legend(loc="upper left")
    ax.set_title(f"Escalabilidad por volumen (configuración {cfg}; cuadro = D con 5x)")
    guardar(fig, "fig11_escalabilidad_volumen")


# 12. Streaming
def f_streaming():
    s = pd.read_csv(RES / "streaming" / "latencias_microlotes.csv")
    fig, ax = plt.subplots(figsize=(7.5, 3))
    ax.bar(s["micro_lote"] - 0.18, s["latencia_llegada_a_prediccion_s"], 0.34, color=AZUL, label="Latencia (llegada → predicción)")
    ax.bar(s["micro_lote"] + 0.18, s["segundos_procesamiento"], 0.34, color=NARANJA, label="Procesamiento del micro-lote")
    ax.set_xlabel("micro-lote"); ax.set_ylabel("segundos"); ax.set_xticks(s["micro_lote"])
    ax.legend(loc="upper right"); ax.set_title("Streaming simulado: latencia por micro-lote (~200 llamadas cada uno)")
    guardar(fig, "fig12_streaming_latencia")


# 13. Memoria
def f_memoria():
    m = pd.read_csv(RES / "memoria_resumen.csv")
    m = m[~m.etiqueta.str.startswith(("diag", "perfil", "esc_"))]
    m["etq"] = m["etiqueta"] + " (VM " + m["limite_vm_gib"].astype(str) + " GiB)"
    m = m.iloc[::-1]
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    colores = [NARANJA if (e == "05_modelos" and l < 4) else AZUL for e, l in zip(m.etiqueta, m.limite_vm_gib)]
    barh(ax, m["etq"], m["pico_total_gib"].values, color=colores, fmt="{:.2f} GiB")
    for lim in sorted(m["limite_vm_gib"].unique()):
        ax.axvline(lim, color=GRIS, linestyle="--", linewidth=1)
        ax.annotate(f"límite {lim} GiB", (lim, len(m) - 0.5), fontsize=8, color=TXT2, ha="right", xytext=(-3, 0),
                    textcoords="offset points")
    ax.set_xlabel("pico de memoria de los 4-5 contenedores (GiB, docker stats)")
    ax.set_title("Memoria máxima por etapa (naranja = intento que falló, R12)")
    guardar(fig, "fig13_memoria")


for f in [f_tiempos_etapas, f_csv_parquet, f_clima_zona, f_superficie_franja, f_congestion, f_optimizaciones,
          f_modelos, f_importancia, f_sesgo, f_escalabilidad, f_volumen, f_streaming, f_memoria]:
    try:
        f()
    except Exception as e:  # noqa: BLE001
        print("ERROR en", f.__name__, "->", e)
(RES / "figuras_generadas.json").write_text(json.dumps(hechas, indent=2), encoding="utf-8")
