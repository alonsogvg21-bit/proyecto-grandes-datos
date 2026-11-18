"""Dashboard del proyecto (Streamlit). Solo lee archivos pequeños de resultados/ que generó Spark en el
clúster; no ejecuta Spark. Las predicciones del formulario vienen de la capa de servicio (08_servicio.py).

    .venv\\Scripts\\streamlit run dashboard\\app.py
"""
import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

RES = Path(__file__).resolve().parent.parent / "resultados"
AZUL, NARANJA, AQUA, GRIS = "#2a78d6", "#eb6834", "#1baf7a", "#9a9890"
ZONA_ES = {"Urban": "Urbana", "Suburban": "Suburbana", "Rural": "Rural"}
CLIMA_ES = {"Clear": "Despejado", "Rain": "Lluvia", "Fog": "Niebla", "Snow": "Nieve"}
SUP_ES = {"Dry": "Seca", "Wet": "Mojada", "Snowy": "Nieve", "Icy": "Hielo", "Standing Water": "Agua estancada"}
PRIO_ES = {"High": "Alta", "Medium": "Media", "Standard": "Estándar"}
COLOR_ZONA = {"Urbana": AZUL, "Suburbana": NARANJA, "Rural": AQUA}

st.set_page_config(page_title="Tiempos de respuesta de emergencias", layout="wide")


@st.cache_data
def leer_csv(rel):
    return pd.read_csv(RES / rel)


@st.cache_data
def leer_json(rel):
    return json.loads((RES / rel).read_text(encoding="utf-8"))


def estilo(fig, alto=360):
    fig.update_layout(height=alto, margin=dict(l=10, r=10, t=80, b=10), plot_bgcolor="white",
                      legend=dict(orientation="h", y=1.02, x=0, yanchor="bottom", title_text=""), font=dict(size=13))
    fig.update_yaxes(gridcolor="#e6e5e1"); fig.update_xaxes(gridcolor="#e6e5e1")
    return fig


st.title("Predicción de tiempos de respuesta de servicios de emergencia")
st.caption("Tercer avance · Grandes Datos (XA) · Datos sintéticos (Kaggle, CC BY 4.0): las relaciones no "
           "prueban causas reales. Procesado con Spark 3.5.9 + HDFS en Docker.")

crit = leer_json("modelos/criterio_exito.json")
plata = leer_json("resumen_plata.json")
stream = leer_json("streaming/resumen.json")
metr = leer_csv("modelos/metricas_regresion.csv")

# ---------------- KPIs
st.subheader("Indicadores principales")
k = st.columns(5)
k[0].metric("Registros limpios (Plata)", f"{plata['filas_plata']:,}")
k[1].metric("Accidentes con tiempo de respuesta", f"{plata['filas_con_accidente']:,}")
k[2].metric("MAE modelo final (regresión lineal)", f"{crit['mae_modelo_final']:.2f} min",
            delta=f"{crit['mae_modelo_final'] - crit['mae_expected_como_prediccion']:.2f} min vs. Expected",
            delta_color="inverse")
k[3].metric("MAE de usar Expected", f"{crit['mae_expected_como_prediccion']:.2f} min")
k[4].metric("Latencia streaming (mediana)", f"{stream['latencia_mediana_s']:.2f} s", help="Simulación con archivos")
mae_lr = crit["mae_regresion_lineal_misma_version"]
st.info("**Criterio de éxito del segundo avance — cumplido en parte.** "
        f"MAE menor que Expected: {'sí' if crit['cumple_mae_menor_que_expected'] else 'no'} "
        f"({crit['mae_modelo_final']:.2f} contra {crit['mae_expected_como_prediccion']:.2f} min). "
        f"MAE menor que la regresión lineal: no, porque el modelo ganador fue la propia regresión lineal "
        f"({mae_lr:.2f} min); Random Forest y GBT no la superaron. Error parecido entre zonas: sí.")

tab1, tab2, tab3, tab4 = st.tabs(["Tiempos por condición", "Comparación de modelos", "Error por subgrupo",
                                  "Estimar tiempo de respuesta"])

# ---------------- Tiempos por clima / zona / hora
with tab1:
    q1 = leer_csv("consultas_sql/q1_clima_zona.csv")
    q1["Zona"] = q1["zona"].map(ZONA_ES); q1["Clima"] = q1["clima"].map(CLIMA_ES)
    c1, c2 = st.columns(2)
    fig = px.bar(q1, x="Clima", y="tiempo_medio_min", color="Zona", barmode="group",
                 color_discrete_map=COLOR_ZONA, category_orders={"Clima": list(CLIMA_ES.values()),
                                                                 "Zona": list(COLOR_ZONA)},
                 labels={"tiempo_medio_min": "minutos"}, title="Tiempo medio por clima y zona",
                 hover_data={"accidentes": True, "tiempo_p90_min": True})
    c1.plotly_chart(estilo(fig), use_container_width=True)
    q2 = leer_csv("consultas_sql/q2_franja_horaria.csv")
    q2["Hora pico"] = q2["hora_pico"].map({1: "Sí", 0: "No"})
    fig = px.bar(q2.sort_values("franja_horaria"), x="franja_horaria", y="tiempo_medio_min", color="Hora pico",
                 barmode="group", color_discrete_map={"Sí": NARANJA, "No": AZUL},
                 labels={"tiempo_medio_min": "minutos", "franja_horaria": "franja horaria"},
                 title="Tiempo medio por franja horaria", hover_data={"accidentes": True})
    c2.plotly_chart(estilo(fig), use_container_width=True)
    c3, c4 = st.columns(2)
    q3 = leer_csv("consultas_sql/q3_superficie_via.csv")
    q3["Superficie"] = q3["superficie"].map(SUP_ES)
    fig = px.bar(q3.sort_values("tiempo_medio_min"), x="tiempo_medio_min", y="Superficie", orientation="h",
                 color_discrete_sequence=[AZUL], labels={"tiempo_medio_min": "minutos"},
                 title="Tiempo medio por superficie de la vía", hover_data={"accidentes": True})
    c3.plotly_chart(estilo(fig, 320), use_container_width=True)
    q5 = leer_csv("consultas_sql/q5_ranking_peores_condiciones.csv")
    q5 = q5.assign(zona=q5["zona"].map(ZONA_ES), clima=q5["clima"].map(CLIMA_ES), superficie=q5["superficie"].map(SUP_ES))
    c4.markdown("**Peores combinaciones de condiciones por zona** (ranking con funciones de ventana)")
    c4.dataframe(q5[["zona", "lugar", "clima", "superficie", "franja_horaria", "accidentes", "tiempo_medio_min"]],
                 hide_index=True, use_container_width=True, height=300)

# ---------------- Modelos
with tab2:
    d = metr.copy()
    d["Versión"] = d["version"].map({"con_expected": "Con Expected", "sin_expected": "Sin Expected", "-": "Línea base"})
    d["Modelo"] = d["modelo"].map({"LR": "Regresión lineal", "RF": "Random Forest", "GBT": "GBT"}).fillna(d["modelo"])
    fig = px.bar(d, x="Modelo", y="mae", color="Versión", barmode="group",
                 color_discrete_map={"Con Expected": AZUL, "Sin Expected": NARANJA, "Línea base": GRIS},
                 labels={"mae": "MAE en prueba (minutos)"}, title="Error medio absoluto (menor es mejor)",
                 hover_data={"rmse": True, "r2": True})
    st.plotly_chart(estilo(fig, 380), use_container_width=True)
    st.dataframe(d[["Modelo", "Versión", "mae", "rmse", "r2", "mae_cv", "segundos_cv", "mejores_parametros"]],
                 hide_index=True, use_container_width=True)
    st.markdown("**Clasificador de ocurrencia de accidentes** (4 % de positivos; pesos de clase)")
    st.dataframe(leer_csv("modelos/metricas_clasificacion.csv")[
        ["modelo", "auc_roc", "auc_pr", "precision", "recall", "f1", "accuracy"]], hide_index=True)

# ---------------- Sesgo
with tab3:
    s = leer_csv("modelos/sesgo_regresion.csv")
    sub = st.radio("Subgrupo", ["Area_Type", "Weather", "franja_horaria"], horizontal=True,
                   format_func={"Area_Type": "Tipo de zona", "Weather": "Clima", "franja_horaria": "Franja horaria"}.get)
    v = s[s.subgrupo == sub].copy()
    larga = pd.concat([
        v[v.modelo == v.modelo.unique()[0]].assign(Serie="Modelo final", mae=lambda x: x.mae_modelo_min),
        v[v.modelo == v.modelo.unique()[1]].assign(Serie="Modelo sin Expected", mae=lambda x: x.mae_modelo_min),
        v[v.modelo == v.modelo.unique()[0]].assign(Serie="Expected como predicción", mae=lambda x: x.mae_expected_min)])
    fig = px.bar(larga, x="valor", y="mae", color="Serie", barmode="group",
                 color_discrete_map={"Modelo final": AZUL, "Modelo sin Expected": NARANJA,
                                     "Expected como predicción": GRIS},
                 labels={"mae": "MAE (minutos)", "valor": ""}, title="Error por subgrupo en el conjunto de prueba",
                 hover_data={"n_prueba": True, "tiempo_real_medio_min": True})
    st.plotly_chart(estilo(fig, 380), use_container_width=True)
    st.caption("Si un grupo tuviera un error mucho mayor, quedaría peor atendido (marco ético del primer avance).")

# ---------------- Formulario (capa de servicio)
with tab4:
    rej = leer_csv("servicio/predicciones_rejilla.csv")
    st.markdown("Predicción **precalculada por Spark** con el modelo final sin Expected (capa de servicio). "
                "Las demás variables toman valores típicos de la zona y el clima.")
    f = st.columns(6)
    zona = f[0].selectbox("Zona", list(ZONA_ES), format_func=ZONA_ES.get)
    clima = f[1].selectbox("Clima", list(CLIMA_ES), format_func=CLIMA_ES.get)
    sup = f[2].selectbox("Superficie", list(SUP_ES), format_func=SUP_ES.get)
    hora = f[3].slider("Hora", 0, 23, 8)
    cong = f[4].select_slider("Congestión", sorted(rej["congestion"].unique()), value=50.0)
    prio = f[5].selectbox("Prioridad", list(PRIO_ES), format_func=PRIO_ES.get)
    sel = rej[(rej.zona == zona) & (rej.clima == clima) & (rej.superficie == sup) & (rej.hora == hora)
              & (rej.congestion == cong) & (rej.prioridad == prio)]
    est = float(sel["tiempo_estimado_min"].iloc[0])
    mae = crit["mae_modelo_final_sin_expected"]
    c1, c2 = st.columns([1, 2])
    c1.metric("Tiempo de respuesta estimado", f"{est:.1f} min", help=f"Error medio del modelo: ±{mae:.2f} min")
    c1.caption(f"Error medio del modelo en prueba: {mae:.2f} min")
    dia = rej[(rej.zona == zona) & (rej.clima == clima) & (rej.superficie == sup) & (rej.congestion == cong)
              & (rej.prioridad == prio)]
    fig = go.Figure(go.Scatter(x=dia["hora"], y=dia["tiempo_estimado_min"], mode="lines+markers",
                               line=dict(color=AZUL, width=2), marker=dict(size=8),
                               hovertemplate="%{x} h: %{y:.1f} min<extra></extra>"))
    fig.add_trace(go.Scatter(x=[hora], y=[est], mode="markers", marker=dict(size=14, color=NARANJA),
                             hovertemplate="seleccionado: %{y:.1f} min<extra></extra>", showlegend=False))
    fig.update_layout(title="Estimación a lo largo del día con las mismas condiciones", showlegend=False,
                      xaxis_title="hora", yaxis_title="minutos")
    fig.update_yaxes(range=[0, max(dia["tiempo_estimado_min"].max(), est) * 1.15])  # eje desde 0: no exagera diferencias
    c2.plotly_chart(estilo(fig, 320), use_container_width=True)
