"""Genera reporte/Tercer_avance_del_proyecto_final.docx.

TODOS los números salen de archivos de resultados/ (no se escriben a mano), y los fragmentos de código se
copian de src/ y scripts/. Se ejecuta en Windows con el venv:
    .venv\\Scripts\\python scripts\\reporte.py
Después, scripts/actualizar_docx.ps1 abre el documento en Word para llenar el índice y los números de página.
"""
import json
import re
from pathlib import Path

import pandas as pd
from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Inches, Pt, RGBColor

R = Path(__file__).resolve().parent.parent
RES, FIG, CAP = R / "resultados", R / "figuras", R / "figuras" / "capturas"
SALIDA = R / "reporte" / "Tercer_avance_del_proyecto_final.docx"
FECHA = "17 de noviembre de 2026"
LOGO = R / "docs" / "logo_itz.png"


# ------------------------------------------------------------------ datos
def j(rel):
    return json.loads((RES / rel).read_text(encoding="utf-8"))


def c(rel):
    return pd.read_csv(RES / rel)


E = j("entorno.json"); V = j("validacion_ingesta.json"); SIM = j("simulacion_fuentes.json")
IS = c("ingesta_inferschema_vs_explicito.csv").set_index("metodo")
CP = c("comparacion_csv_parquet.csv"); FU = c("fuentes_heterogeneas.csv")
DIC = pd.read_csv(RES / "diccionario_datos.csv", keep_default_na=False)  # "None" y "N/A" son valores reales
LR = c("limpieza_reglas.csv").set_index("regla"); NR = j("nulos_estrategia_datos_reales.json")
PN = j("prueba_nulos_inyectados.json"); RP = j("resumen_plata.json"); OR = j("oro_resumen.json")
FG = c("fuga_datos.csv"); FC = j("fuga_correlaciones.json")["correlacion_con_tiempo_real_filas_con_accidente"]
FE = c("fuga_evidencia_clasificacion.csv").set_index("Accident_Occurred")
Q1 = c("consultas_sql/q1_clima_zona.csv"); Q2 = c("consultas_sql/q2_franja_horaria.csv")
Q3 = c("consultas_sql/q3_superficie_via.csv"); Q4 = c("consultas_sql/q4_congestion.csv")
Q5 = c("consultas_sql/q5_ranking_peores_condiciones.csv"); Q6 = c("consultas_sql/q6_tasa_accidentes_clima_zona.csv")
RQ = c("consultas_sql/resumen_consultas.csv"); OPT = c("consultas_sql/optimizaciones.csv")
MR = c("modelos/metricas_regresion.csv"); MC = c("modelos/metricas_clasificacion.csv").set_index("modelo")
CE = j("modelos/criterio_exito.json"); CI = j("modelos/clasificacion_info.json")
IR = c("modelos/importancia_variables_regresion.csv"); ICL = c("modelos/importancia_variables_clasificacion.csv")
SR = c("modelos/sesgo_regresion.csv"); SC = c("modelos/sesgo_clasificacion.csv")
ST = j("streaming/resumen.json"); SL = c("streaming/latencias_microlotes.csv")
ESC = c("escalabilidad/corridas.csv"); ESC = ESC[ESC.rep > 0]; VOL = j("escalabilidad/volumenes.json")
MEM = c("memoria_resumen.csv"); T = c("tiempos_etapas.csv"); SV = j("servicio/resumen.json")


def opt(variante):
    return OPT.loc[OPT.variante == variante].iloc[0]


def mr(modelo, version):
    return MR[(MR.modelo == modelo) & (MR.version == version)].iloc[0]


def n(x, d=2):
    """Número con separador de miles y d decimales."""
    if isinstance(x, (int,)) or (isinstance(x, float) and d == 0):
        return f"{x:,.0f}"
    return f"{x:,.{d}f}"


EXP_MAE = MR.loc[MR.modelo == "Expected como predicción", "mae"].iloc[0]
MEDIA_MAE = MR.loc[MR.modelo == "Media de entrenamiento", "mae"].iloc[0]
med_cfg = ESC[ESC.volumen == "v100"].groupby("config")[["limpieza_s", "consulta_s", "entrenamiento_s", "total_s"]].median()
SPEED = med_cfg.loc["A", "total_s"] / med_cfg["total_s"]
T5B = ESC[(ESC.config == "B") & (ESC.volumen == "v5x")].total_s.median()
T5D = ESC[(ESC.config == "D") & (ESC.volumen == "v5x")].total_s.median()


# ------------------------------------------------------------------ documento y estilos
doc = Document()
sec = doc.sections[0]
sec.page_width, sec.page_height = Inches(8.5), Inches(11)
for m in ("left_margin", "right_margin", "top_margin", "bottom_margin"):
    setattr(sec, m, Cm(2.5))
st = doc.styles
st["Normal"].font.name = "Arial"; st["Normal"].font.size = Pt(11)
st["Normal"].element.rPr.rFonts.set(qn("w:eastAsia"), "Arial")
st["Normal"].paragraph_format.space_after = Pt(6); st["Normal"].paragraph_format.line_spacing = 1.15
for nombre, tam, antes in (("Heading 1", 15, 18), ("Heading 2", 12.5, 12), ("Heading 3", 11.5, 10), ("Title", 22, 0)):
    s = st[nombre]; s.font.name = "Arial"; s.font.size = Pt(tam); s.font.bold = True
    s.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F) if nombre != "Title" else RGBColor(0, 0, 0)
    s.element.rPr.rFonts.set(qn("w:eastAsia"), "Arial"); s.element.rPr.rFonts.set(qn("w:ascii"), "Arial")
    s.element.rPr.rFonts.set(qn("w:hAnsi"), "Arial")
    s.paragraph_format.space_before = Pt(antes); s.paragraph_format.space_after = Pt(6)
    s.paragraph_format.keep_with_next = True
cap = st["Caption"]; cap.font.name = "Arial"; cap.font.size = Pt(9); cap.font.italic = False
cap.font.bold = False; cap.font.color.rgb = RGBColor(0x40, 0x40, 0x40)
cap.paragraph_format.space_after = Pt(10)

CONT = {"fig": 0, "tab": 0, "cod": 0}
MAPA_REF = R / "scratch" / "reporte_referencias.json"
REF_PREVIA = json.loads(MAPA_REF.read_text(encoding="utf-8")) if MAPA_REF.exists() else {}
REF = {}


def ref(clave):
    """Número de una figura/tabla/fragmento por su clave (tomado de la pasada anterior)."""
    return str(REF_PREVIA.get(clave, "?"))


def con_refs(texto):
    # acepta {{clave}} y {clave} (dentro de f-strings las llaves dobles quedan sencillas)
    return re.sub(r"\{\{?([a-z0-9_]+)\}\}?",
                  lambda m: ref(m.group(1)) if m.group(1) in REF_PREVIA else m.group(0), texto)


def campo(run, instr):
    for tipo, texto in (("begin", None), (None, instr), ("separate", None), (None, "1"), ("end", None)):
        if tipo:
            e = OxmlElement("w:fldChar"); e.set(qn("w:fldCharType"), tipo); run._r.append(e)
        elif texto == instr:
            e = OxmlElement("w:instrText"); e.set(qn("xml:space"), "preserve"); e.text = instr; run._r.append(e)
        else:
            e = OxmlElement("w:t"); e.text = texto; run._r.append(e)


def P(texto, estilo=None, alineacion=None, tam=None, despues=None, sangria_francesa=False):
    """Párrafo con **negritas** y `código` en línea."""
    texto = con_refs(texto)
    p = doc.add_paragraph(style=estilo)
    if alineacion is not None:
        p.alignment = alineacion
    if despues is not None:
        p.paragraph_format.space_after = Pt(despues)
    if sangria_francesa:
        p.paragraph_format.left_indent = Cm(1.27); p.paragraph_format.first_line_indent = Cm(-1.27)
    for parte in re.split(r"(\*\*.+?\*\*|`.+?`)", texto):
        if not parte:
            continue
        if parte.startswith("**"):
            r = p.add_run(parte[2:-2]); r.bold = True
        elif parte.startswith("`"):
            r = p.add_run(parte[1:-1]); r.font.name = "Consolas"; r.font.size = Pt(10)
        else:
            r = p.add_run(parte)
        if tam:
            r.font.size = Pt(tam)
    return p


def lista(items):
    for it in items:
        p = P(it, estilo="List Bullet", despues=2)
        p.paragraph_format.line_spacing = 1.1


def H1(t):
    doc.add_heading(t, level=1)


def H2(t):
    doc.add_heading(t, level=2)


def H3(t):
    doc.add_heading(t, level=3)


def sombreado(celda, color):
    tcPr = celda._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd"); shd.set(qn("w:val"), "clear"); shd.set(qn("w:color"), "auto"); shd.set(qn("w:fill"), color)
    tcPr.append(shd)


def tabla(titulo, encabezados, filas, anchos_cm, tam=9, fuente=None, clave=None):
    CONT["tab"] += 1
    if clave:
        REF[clave] = CONT["tab"]
    p = P(f"**Tabla {CONT['tab']}.** {titulo}", estilo="Caption", despues=3)
    p.paragraph_format.keep_with_next = True
    t = doc.add_table(rows=1, cols=len(encabezados))
    t.style = "Table Grid"; t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for i, h in enumerate(encabezados):
        cel = t.rows[0].cells[i]; cel.text = ""
        r = cel.paragraphs[0].add_run(str(h)); r.bold = True; r.font.size = Pt(tam)
        sombreado(cel, "DCE6F1")
    for fila in filas:
        cels = t.add_row().cells
        for i, v in enumerate(fila):
            cels[i].text = ""
            par = cels[i].paragraphs[0]
            for parte in re.split(r"(\*\*.+?\*\*)", str(v)):
                if parte:
                    r = par.add_run(parte[2:-2] if parte.startswith("**") else parte)
                    r.bold = parte.startswith("**"); r.font.size = Pt(tam)
    for fila in t.rows:
        for i, cel in enumerate(fila.cells):
            cel.width = Cm(anchos_cm[i])
            for par in cel.paragraphs:
                par.paragraph_format.space_after = Pt(1); par.paragraph_format.line_spacing = 1.0
    # repetir encabezado si la tabla pasa de página
    trPr = t.rows[0]._tr.get_or_add_trPr(); h = OxmlElement("w:tblHeader"); h.set(qn("w:val"), "true"); trPr.append(h)
    if fuente:
        P(f"Fuente: {fuente}", tam=8, despues=10)
    else:
        doc.add_paragraph().paragraph_format.space_after = Pt(2)
    return CONT["tab"]


def figura(ruta, titulo, ancho_cm=15.5, alto_max_cm=None, clave=None):
    CONT["fig"] += 1
    if clave:
        REF[clave] = CONT["fig"]
    p = doc.add_paragraph(); p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.keep_with_next = True
    if alto_max_cm:
        p.add_run().add_picture(str(ruta), height=Cm(alto_max_cm))
    else:
        p.add_run().add_picture(str(ruta), width=Cm(ancho_cm))
    P(f"**Figura {CONT['fig']}.** {titulo}", estilo="Caption", alineacion=WD_ALIGN_PARAGRAPH.CENTER)
    return CONT["fig"]


def fragmento(archivo, inicio, lineas, titulo, hasta=None, clave=None):
    """Copia `lineas` líneas de un archivo del repositorio desde la línea que contiene `inicio`."""
    texto = (R / archivo).read_text(encoding="utf-8").splitlines()
    i = next(k for k, l in enumerate(texto) if inicio in l)
    bloque = texto[i:i + lineas]
    if hasta:
        bloque = texto[i:next(k for k in range(i, len(texto)) if hasta in texto[k]) + 1]
    CONT["cod"] += 1
    if clave:
        REF[clave] = CONT["cod"]
    P(f"**Fragmento {CONT['cod']}.** {titulo} (`{archivo}`, línea {i + 1})", tam=9, despues=2).paragraph_format.keep_with_next = True
    for k, linea in enumerate(bloque):
        p = doc.add_paragraph(); pf = p.paragraph_format
        pf.space_after = Pt(0); pf.space_before = Pt(0); pf.line_spacing = 1.0; pf.left_indent = Cm(0.3)
        if k < len(bloque) - 1:
            pf.keep_with_next = True
        pPr = p._p.get_or_add_pPr(); shd = OxmlElement("w:shd")
        shd.set(qn("w:val"), "clear"); shd.set(qn("w:color"), "auto"); shd.set(qn("w:fill"), "F2F2F2"); pPr.append(shd)
        r = p.add_run(linea if linea else " "); r.font.name = "Consolas"; r.font.size = Pt(8)
        r._r.get_or_add_rPr().rFonts.set(qn("w:hAnsi"), "Consolas")
    doc.add_paragraph().paragraph_format.space_after = Pt(2)


def salto():
    doc.add_paragraph().add_run().add_break(WD_BREAK.PAGE)


# ------------------------------------------------------------------ PORTADA
if LOGO.exists():
    pl = doc.add_paragraph(); pl.add_run().add_picture(str(LOGO), width=Cm(4.6))
for txt, tam, neg, desp in [("Tecnológico Nacional de México", 20, True, 4), ("Instituto Tecnológico de Zacatepec", 18, True, 4),
                            ("Ing. Sistemas Computacionales", 16, False, 40)]:
    P(f"**{txt}**" if neg else txt, alineacion=WD_ALIGN_PARAGRAPH.CENTER, tam=tam, despues=desp)
P("**Reporte de desarrollo técnico e implementación**", alineacion=WD_ALIGN_PARAGRAPH.CENTER, tam=24, despues=12)
P("Predicción de tiempos de respuesta de servicios de emergencia a partir de condiciones del entorno",
  alineacion=WD_ALIGN_PARAGRAPH.CENTER, tam=14, despues=40)
# Los nombres se leen de un archivo local que NO se sube al repositorio (scripts/datos_portada.json):
#   {"integrantes": ["Nombre Apellidos NúmeroDeControl", "..."]}
_dp = R / "scripts" / "datos_portada.json"
INTEGRANTES = (json.loads(_dp.read_text(encoding="utf-8"))["integrantes"] if _dp.exists()
               else ["Integrante 1 (número de control)", "Integrante 2 (número de control)"])
for txt, desp in [("**Integrantes del equipo:**", 2)] + [(x, 2) for x in INTEGRANTES[:-1]] + [(INTEGRANTES[-1], 24)] + [
                  ("Unidad: III | Tercer avance del proyecto final", 24), ("**Materia:** Grandes Datos", 2), ("**Grupo:** XA", 40),
                  (f"Zacatepec, Morelos, {FECHA}", 2)]:
    P(txt, alineacion=WD_ALIGN_PARAGRAPH.CENTER, tam=12, despues=desp)

# Sección nueva para el contenido (la portada no lleva número de página)
nueva = doc.add_section(WD_SECTION.NEW_PAGE)
pie = nueva.footer; pie.is_linked_to_previous = False
pp = pie.paragraphs[0]; pp.alignment = WD_ALIGN_PARAGRAPH.RIGHT
rr = pp.add_run("Página "); rr.font.size = Pt(9); r2 = pp.add_run(); r2.font.size = Pt(9); campo(r2, "PAGE")
doc.sections[0].footer.is_linked_to_previous = False

# ------------------------------------------------------------------ ÍNDICE
P("**Índice**", tam=15, despues=10)
campo(doc.add_paragraph().add_run(), 'TOC \\o "1-2" \\h \\z \\u')
salto()

# ------------------------------------------------------------------ INTRODUCCIÓN
H1("Introducción")
P("En el **primer avance** (Reporte de fundamentación) se justificó el proyecto: el tiempo que tarda una "
  "ambulancia, patrulla o unidad de bomberos depende de condiciones que se acumulan, como el clima, la "
  "visibilidad, el estado de la vía y el tráfico. En el **segundo avance** (Reporte de planeación) se definió "
  "cómo construirlo: una arquitectura por lotes inspirada en la arquitectura Lambda, un data lake en tres capas "
  "(Bronce, Plata y Oro) en formato Parquet, procesamiento con PySpark y Spark SQL, modelos con Spark MLlib, un "
  "dashboard en Streamlit y la metodología CRISP-DM.")
P("Este tercer avance responde a la pregunta **¿qué se construyó y qué resultados dio?** Aquí se documenta el "
  "pipeline que se ejecutó de verdad sobre el dataset *Emergency Dispatch & Traffic Physics Dataset* "
  f"(Ihab, 2026), con {n(V['filas_obtenidas'], 0)} registros y {V['columnas_datos_obtenidas']} columnas: la ingesta y "
  "limpieza de los datos, las consultas con Spark SQL, una simulación de streaming, los modelos de regresión y "
  "clasificación, la prueba de escalabilidad y el dashboard. Todos los números de este documento salen de los "
  "archivos que generó el código al ejecutarse (carpeta `resultados/` del repositorio), y los problemas que se "
  "presentaron se registraron en una bitácora (`resultados/bitacora_retos.md`).")
P("En términos de CRISP-DM, este avance cubre la preparación de los datos, el modelado y la evaluación, y deja "
  "un primer despliegue en el dashboard. Algunas decisiones del plan cambiaron al ejecutar el proyecto; la Tabla {{t_cambios}} "
  "resume esos cambios y su razón.")
tabla("Cambios respecto al segundo avance.", ["Plan (segundo avance)", "Lo que se hizo", "Razón"], [
    ["Spark en modo local dentro de un contenedor Jupyter", "Clúster Spark 3.5.9 Standalone + HDFS en Docker (el de las prácticas 7 y 8)",
     "PySpark en Windows no pudo escribir Parquet sin winutils (bitácora R4); el clúster de las prácticas ya funcionaba"],
    ["Java 17", f"OpenJDK {E['procesamiento']['scala_java_contenedor'].split()[-1]} (incluido en la imagen oficial de Spark)", "Es el Java de la imagen apache/spark:3.5.9"],
    ["Regresión con todas las filas", f"Regresión solo con las {n(RP['filas_con_accidente'], 0)} filas con accidente",
     "El tiempo de respuesta vale 0 en el 95.9 % de las filas (todas las que no tienen accidente, R8)"],
    ["Solo regresión", "Se agregó un clasificador de Accident_Occurred con todas las filas", "Aprovechar las 200,000 filas y la prueba de escalabilidad"],
    ["Nombres del plan (Actual_Response_Time, Holiday_Indicator, Road_Surface…)",
     "Nombres reales: Actual_Response_Time_min, Is_Holiday, Road_Condition, Baseline_Expected_Response_Time_min, Road_Type, Driver_Experience_yrs",
     "Así vienen en el archivo de Kaggle"],
    ["Dataset sintético y limpio (primer avance)", f"Se encontraron {n(V['nulos_totales_datos'], 0)} nulos, 597 duplicados, texto mal escrito y un código de error 999",
     "Revisión real de los datos (sección 1.2)"],
    ["RAM mínima de 8 GB", "8 GB instalados (7.19 GB utilizables); memoria de Docker subida a 4.31 GiB", "Falta de memoria al entrenar (R12)"],
], [5, 5.5, 5.5], clave="t_cambios")

# ------------------------------------------------------------------ 1. ETL
H1("1. Descripción de la Ingesta y Limpieza de Datos (ETL/ELT)")
P("El proceso sigue la idea de ETL (extraer, transformar y cargar): se extrae el archivo original, se guarda una "
  "copia fiel y después se limpia y transforma por capas. Todo el procesamiento se hizo con Spark dentro del "
  "clúster de Docker, y los datos se guardaron en HDFS (el sistema de archivos distribuido de Hadoop) bajo "
  "`/bigdata/proyecto`. La Figura {{f_tiempos}} muestra el tiempo que tomó cada etapa del pipeline.")
figura(FIG / "fig01_tiempos_etapas.png", "Tiempo de cada etapa del pipeline en el clúster (suma de los pasos medidos; "
       "no incluye el arranque ni el calentamiento). Fuente: resultados/tiempos_etapas.csv.", 14, clave="f_tiempos")
P("El entrenamiento de modelos es, por mucho, la etapa más larga, porque incluye la validación cruzada de seis "
  "modelos de regresión y dos de clasificación. La ingesta y la limpieza tardan menos de un minuto cada una.")

H2("1.1 Estrategias de extracción de fuentes heterogéneas")
P("El dataset llega como un solo archivo CSV, pero en un sistema real sus columnas vendrían de **fuentes "
  "heterogéneas** (de distinto tipo y formato). Para preparar el diseño, las 29 columnas se agruparon según la "
  "fuente de la que vendrían. La Tabla {{t_fuentes}} muestra cada grupo, su formato típico en la vida real y cómo se extraería.")
tabla("Fuentes de datos de un sistema real y cómo se extraerían.", ["Fuente", "Columnas", "Formato real", "Extracción", "Frecuencia"],
      [[f.fuente.replace("_", " "), f"{f.n_columnas}: " + f.columnas.replace(" | ", ", "), f.formato_real, f.extraccion, f.frecuencia]
       for f in FU.itertuples()], [2.3, 4.7, 3.0, 3.8, 2.2], tam=8, fuente="resultados/fuentes_heterogeneas.csv", clave="t_fuentes")
P("**Lectura con esquema explícito.** El CSV se leyó con un esquema definido a mano (`StructType`), donde se "
  "indica el nombre y el tipo de cada columna, en lugar de `inferSchema`, que hace que Spark lea todo el archivo "
  "una vez más solo para adivinar los tipos. Así la lectura es más rápida y se evitan tipos equivocados (por "
  "ejemplo, fechas leídas como texto). Los Fragmentos {{c_esquema}} y {{c_esquema2}} muestran el inicio del esquema y las opciones de lectura.")
fragmento("src/01_ingesta.py", "ESQUEMA = T.StructType([", 7, "Inicio del esquema explícito de las 29 columnas", clave="c_esquema")
fragmento("src/01_ingesta.py", 'OPC_CSV = {"header"', 2, "Opciones de lectura del CSV (formato del Timestamp con nanosegundos)", clave="c_esquema2")
ie, ii = IS.loc["esquema_explicito"], IS.loc["inferSchema"]
P(f"Con el esquema explícito, leer el CSV completo tardó **{ie.segundos_mediana:.2f} s** contra "
  f"**{ii.segundos_mediana:.2f} s** con inferSchema (mediana de 3 repeticiones alternadas, después de calentar la "
  f"JVM), es decir, {ii.segundos_mediana / ie.segundos_mediana:.1f} veces más rápido. En este dataset los tipos "
  "inferidos coincidieron con los del esquema, así que la ventaja aquí fue el tiempo.")
P(f"**Demostración con dos formatos (simulación).** Para mostrar cómo Spark integra fuentes distintas, las "
  f"columnas de clima ({', '.join(SIM['columnas_json'][1:])}) se exportaron a JSON Lines con su `Record_ID`, y las "
  f"otras {SIM['n_columnas_csv']} columnas a CSV. Después se leyeron por separado y se unieron con un join por "
  f"`Record_ID`. **Esto es una simulación**: los dos archivos salen del mismo CSV. La unión tardó "
  f"{SIM['segundos_join']:.2f} s y devolvió {n(SIM['filas_unidas'], 0)} filas, más que las originales. Esto sirvió "
  "para descubrir que había `Record_ID` repetidos: cada ID con 2 copias genera 4 filas en el join. Sin duplicados, "
  f"la unión dio {n(SIM['filas_unidas_sin_duplicados'], 0)} filas y {SIM['filas_distintas_vs_original_sin_duplicados']} "
  "diferencias con el original.")
P("**Capa Bronce.** Se guardó una copia fiel del CSV en Parquet, con dos columnas de control: `fecha_ingesta` "
  "(cuándo se cargó) y `archivo_origen` (de qué archivo salió). La validación (Tabla {{t_valid}}) confirmó el número de filas, "
  "de columnas y los tipos.")
tabla("Validación de la capa Bronce.", ["Revisión", "Resultado"], [
    ["Filas", f"{n(V['filas_obtenidas'], 0)} (esperadas {n(V['filas_esperadas'], 0)})"],
    ["Columnas de datos / de control", f"{V['columnas_datos_obtenidas']} / {len(V['columnas_control'])} (total {V['columnas_totales_bronce']})"],
    ["Tipos iguales al esquema", "Sí" if V["tipos_coinciden_con_esquema"] else "No"],
    ["Record_ID únicos", n(V["record_id_unicos"], 0)],
    ["Valores nulos", f"{n(V['nulos_totales_datos'], 0)} ({', '.join(f'{k}: {n(v, 0)}' for k, v in V['nulos_por_columna'].items() if v)})"],
    ["Timestamps que no se pudieron leer", str(V["timestamps_nulos_por_formato"])],
], [5, 11], fuente="resultados/validacion_ingesta.json", clave="t_valid")
P("El diccionario de datos completo (nombre, tipo, fuente, descripción, ejemplo y porcentaje de nulos) está en "
  "el Anexo A y en `resultados/diccionario_datos.csv`.")

H2("1.2 Preprocesamiento, manejo de valores nulos y transformación a escala masiva")
P("La limpieza se hizo sobre Bronce y produjo la capa **Plata**. Antes de programar las reglas se revisaron los "
  "rangos y las combinaciones de valores, y aparecieron problemas que el primer avance no esperaba, porque se "
  "pensaba que el dataset era sintético y limpio. La Tabla {{t_reglas}} resume cada regla y cuántos registros afectó.")
filas_l = []
for k in ["L1", "L2", "L3", "L4", "L5", "L6", "L7"]:
    f = LR.loc[k]
    filas_l.append([k, f.descripcion, n(int(f.registros_afectados), 0), f.accion])
tabla("Reglas de limpieza y registros afectados.", ["Regla", "Problema", "Registros", "Acción"], filas_l, [1.2, 7.3, 1.8, 5.7],
      tam=8.5, fuente="resultados/limpieza_reglas.csv", clave="t_reglas")
P(f"Al final, Plata quedó con **{n(RP['filas_plata'], 0)} filas** ({n(RP['filas_bronce'] - RP['filas_plata'], 0)} "
  f"menos que Bronce, todas por duplicados). Las reglas de rango y de consistencia no encontraron errores: las "
  "horas, fechas y días de la semana coinciden con el `Timestamp`, y las filas sin accidente siempre tienen tiempo 0, "
  "severidad 'No Accident' y prioridad 'N/A'. Los valores 'None' y 'N/A' no se tomaron como nulos, porque significan "
  "\"no hay intersección\" o \"no hubo accidente\".")
P(f"**Valores nulos.** Se encontraron nulos reales en `Visibility_m` ({n(NR['nulos_antes']['Visibility_m'], 0)}), "
  f"`Driver_Experience_yrs` ({n(NR['nulos_antes']['Driver_Experience_yrs'], 0)}) y en las "
  f"{n(NR['nulos_antes']['Recorded_Speed_kmh'], 0)} velocidades de 999 km/h que se convirtieron a nulo. La estrategia "
  "(Fragmento {{c_nulos}}) fue: eliminar las filas sin variable objetivo; en las numéricas, rellenar con la mediana usando "
  "`Imputer` de MLlib y agregar una columna que indica que el valor faltaba; y en las categóricas, usar la palabra "
  f"'Desconocido'. Las medianas fueron {', '.join(f'{k} = {v:.2f}' for k, v in NR['medianas'].items())}.")
fragmento("src/02_plata.py", "def estrategia_nulos", 0, "Estrategia de manejo de nulos", hasta="return df, rep", clave="c_nulos")
err = PN["error_imputacion_vs_valor_real"]
P(f"Como los datos reales no tenían nulos en categóricas ni en el objetivo, la estrategia se probó en una **copia de "
  f"prueba con 5 % de nulos inyectados** al azar (seed=42) en 3 numéricas, 2 categóricas y el objetivo. Después "
  f"de aplicarla quedaron 0 nulos y se eliminaron las {n(PN['filas_eliminadas_sin_objetivo'], 0)} filas sin objetivo "
  "(Tabla {{t_prueba}}). La tabla también muestra una limitación: rellenar con la mediana completa el hueco, pero el valor "
  "queda lejos del real (el error es parecido a la desviación estándar de la variable).")
tabla("Prueba de la estrategia con 5 % de nulos inyectados (copia de prueba).",
      ["Columna", "Nulos inyectados", "Nulos después", "Error medio vs. valor real", "Desv. estándar real"],
      [[k, n(PN["nulos_antes"][k], 0), n(PN["nulos_despues"][k], 0),
        f"{err[k]['error_medio_absoluto']:.2f}" if k in err else "—", f"{err[k]['desviacion_estandar_real']:.2f}" if k in err else "—"]
       for k in PN["nulos_antes"]], [4.5, 2.8, 2.5, 3.3, 3], fuente="resultados/prueba_nulos_inyectados.json", clave="t_prueba")
iq = RP["iqr_tiempo_respuesta"]
P(f"**Valores atípicos.** Con el método IQR (rango intercuartílico: se marca como atípico lo que queda más de 1.5 "
  f"veces el rango entre el cuartil 1 y el 3), aplicado solo a las {n(RP['filas_con_accidente'], 0)} filas con "
  f"accidente, el rango normal del tiempo de respuesta fue de {iq['limite_inferior']:.2f} a {iq['limite_superior']:.2f} "
  f"minutos y quedaron {iq['atipicos']} registros fuera. Se marcaron en la columna `rt_atipico_iqr`, pero no se "
  "borraron, porque un tiempo muy largo en una emergencia es justo lo que interesa predecir.")
P("**Plata particionada.** Plata se guardó particionada por `Area_Type`, es decir, en una carpeta por tipo de zona "
  f"(Urban {n(RP['particiones_area_type']['Urban'], 0)}, Suburban {n(RP['particiones_area_type']['Suburban'], 0)} y "
  f"Rural {n(RP['particiones_area_type']['Rural'], 0)} filas). Así, una consulta que filtra por zona solo lee la "
  "carpeta que necesita (sección 2.2).")
P("**Capa Oro.** Sobre Plata se crearon variables derivadas con transformaciones de Spark (Fragmento {{c_derivadas}}) y se "
  "prepararon los conjuntos para los modelos. La Tabla {{t_derivadas}} muestra qué porcentaje de las filas tiene cada variable "
  "derivada en 1.")
fragmento("src/features.py", "def variables_derivadas", 20, "Variables derivadas de la capa Oro", clave="c_derivadas")
d = OR["pct_filas_con_variable_derivada_en_1"]
tabla("Variables derivadas (porcentaje de filas con valor 1).", ["Variable", "Regla", "% de filas"], [
    ["hora_pico", "Time_of_Day es Morning Peak o Evening Peak", f"{d['hora_pico']:.2f}"],
    ["fin_de_semana", "Sábado o domingo", f"{d['fin_de_semana']:.2f}"],
    ["clima_adverso", "Lluvia, nieve o niebla", f"{d['clima_adverso']:.2f}"],
    ["via_peligrosa", "Superficie distinta de seca", f"{d['via_peligrosa']:.2f}"],
    ["visibilidad_baja", "Visibilidad menor a 1,000 m", f"{d['visibilidad_baja']:.2f}"],
    ["congestion_alta", "Índice de congestión de 75 o más", f"{d['congestion_alta']:.2f}"],
    ["exceso_velocidad", "Velocidad registrada mayor al límite", f"{d['exceso_velocidad']:.2f}"],
    ["franja_horaria", "Madrugada (0-5), mañana (6-11), tarde (12-17) o noche (18-23)", "—"],
    ["hora_sin, hora_cos", "La hora como círculo, para que las 23 h queden cerca de las 0 h", "—"],
], [3.5, 9.5, 3], fuente="resultados/oro_resumen.json", clave="t_derivadas")
P("**Revisión de fuga de datos.** La fuga de datos ocurre cuando el modelo usa información que en la vida real solo "
  "se conoce después de lo que se quiere predecir; así el modelo parece muy bueno en pruebas, pero no sirve en la "
  "práctica. Se revisó columna por columna cuándo se conoce cada dato en un despacho real (Tabla {{t_fuga}}). En la "
  "regresión se excluyeron `Accident_Severity` (se confirma al llegar), `Road_Closure_Duration_min` y "
  "`rt_atipico_iqr` (sale del propio objetivo). En el clasificador se excluyó todo lo que solo existe si hubo "
  "accidente.")
tabla("Revisión de fuga de datos: cuándo se conoce cada columna y en qué modelo se usa.",
      ["Columna", "Cuándo se conoce", "Regresión", "Clasificación", "Razón"],
      [[f.columna, f.disponible, f.regresion, f.clasificacion, f.razon] for f in FG.itertuples()],
      [3.6, 2.9, 2.0, 2.0, 5.5], tam=7.5, fuente="resultados/fuga_datos.csv", clave="t_fuga")
P(f"Dos columnas merecen atención. `Baseline_Expected_Response_Time_min` (Expected) tiene una correlación de "
  f"{FC['Baseline_Expected_Response_Time_min']:.2f} con el tiempo real, por eso los modelos se entrenaron con y sin "
  f"ella. Y `Congestion_Index` es mucho mayor en las filas con accidente ({FE.loc[1, 'media_Congestion_Index']:.1f} "
  f"contra {FE.loc[0, 'media_Congestion_Index']:.1f}); con datos sintéticos no se puede saber si la congestión causa el "
  "accidente o el accidente causa la congestión, así que se dejó como entrada y se menciona como limitación.")
P(f"**Codificación y división.** Las variables categóricas se convirtieron a números con `StringIndexer` y "
  f"`OneHotEncoder`, y todas se juntaron en un vector con `VectorAssembler`, dentro de un `Pipeline` de MLlib "
  f"(Fragmento {{c_pipeline}}) ajustado solo con los datos de entrenamiento. La división fue 80/20 con seed=42: la regresión quedó "
  f"con {n(OR['regresion']['train'], 0)} filas de entrenamiento y {n(OR['regresion']['test'], 0)} de prueba, y el "
  f"clasificador con {n(OR['clasificacion']['train'], 0)} y {n(OR['clasificacion']['test'], 0)}, en una división "
  f"estratificada que mantiene el porcentaje de accidentes ({OR['clasificacion']['pct_positivos_train']:.2f} % y "
  f"{OR['clasificacion']['pct_positivos_test']:.2f} %).")
fragmento("src/features.py", "def etapas_preprocesamiento", 12, "Pipeline de codificación", clave="c_pipeline")
P("**Transformación a escala masiva.** Todo el proceso usa transformaciones distribuidas de Spark: no se usó pandas "
  "sobre el dataset completo. pandas solo se usa en Windows para dibujar gráficas a partir de resultados pequeños. "
  "Gracias a esto, el mismo código funcionaría en un clúster con más nodos o con millones de registros diarios. "
  "Además, Parquet ocupa mucho menos espacio que el CSV y se lee más rápido cuando solo se necesitan algunas "
  "columnas, porque guarda los datos por columnas y comprimidos (Figura {{f_csv}}).")
figura(FIG / "fig02_csv_vs_parquet.png", "Tamaño y tiempo de lectura de CSV y Parquet en HDFS. "
       "Fuente: resultados/comparacion_csv_parquet.csv.", 14, clave="f_csv")
csv_, pq_ = CP.iloc[0], CP.iloc[1]
P(f"El Parquet de Bronce ocupa {pq_.tamano_mb:.2f} MB contra {csv_.tamano_mb:.2f} MB del CSV "
  f"({100 * (1 - pq_.tamano_mb / csv_.tamano_mb):.0f} % menos). Para calcular el promedio de una columna, Parquet tardó "
  f"{pq_.agregado_1_columna_s_mediana:.2f} s contra {csv_.agregado_1_columna_s_mediana:.2f} s del CSV, porque solo lee "
  "esa columna; al leer todas las columnas la diferencia es menor.")

# ------------------------------------------------------------------ 2. MODELO
H1("2. Desarrollo e Implementación del Modelo")
H2("2.1 Configuración del entorno distribuido o clúster")
P("Se usó el clúster de las prácticas 7 y 8 de la materia: **Apache Spark 3.5.9 en modo Standalone** (un nodo "
  "maestro y un trabajador) y **HDFS 3.3.6** (NameNode y DataNode), todo en Docker Desktop sobre Windows 11. "
  "Para no modificar las prácticas, el proyecto agrega un archivo de sobrescritura (`docker/docker-compose.proyecto.yml`) "
  "que se combina con el `docker-compose.yml` original, y una imagen propia que solo agrega numpy, que MLlib "
  "necesita (Tabla {{t_entorno}}).")
pr = E["procesamiento"]; an = E["anfitrion"]
tabla("Entorno de ejecución.", ["Elemento", "Valor"], [
    ["Equipo", f"{an['procesador']}, {an['nucleos_fisicos']} núcleos / {an['nucleos_logicos']} hilos; {an['ram_texto_reporte']}"],
    ["Sistema operativo", an["sistema_operativo"]],
    ["Docker", f"{E['docker']['version']}; máquina virtual WSL2 con {E['docker']['vm_memoria_gib']} GiB (.wslconfig, R12)"],
    ["Spark", f"{pr['spark_version']} Standalone; {pr['scala_java_contenedor']}; Python {pr['python_contenedor'].split()[-1]} en los contenedores"],
    ["Imagen", pr["imagen_spark"]],
    ["HDFS", f"{pr['imagen_hadoop']}; replicación {pr['hdfs_replicacion']}; data lake en {pr['lago_datos']}"],
    ["Worker", "spark-worker: 2 núcleos y 2 GB (para la prueba de escalabilidad, spark-worker-2: 2 núcleos y 1 GB)"],
    ["Ejecución", "spark-submit desde spark-master (el driver vive ahí, a diferencia de las prácticas)"],
    ["Windows", "Python 3.11 solo para gráficas, Streamlit, el reporte y las capturas"],
], [3.5, 12.5], fuente="resultados/entorno.json", clave="t_entorno")
P("Cada etapa se lanza con `spark-submit` desde el contenedor `spark-master` (Fragmento {{c_ejecutar}}). En las prácticas el "
  "driver (el proceso que coordina la aplicación) vivía en `spark-worker`; en el proyecto se movió a `spark-master` "
  "para que no compita por memoria con el ejecutor (el proceso que hace el cálculo).")
fragmento("scripts/ejecutar.sh", "docker exec -e PYTHONUNBUFFERED=1", 10, "Lanzamiento de cada etapa en el clúster", clave="c_ejecutar")
P("La configuración de la SparkSession y su justificación es la siguiente:")
lista([f"**master** `{pr['master_url']}`: el clúster Standalone. En las pruebas de escalabilidad se cambió el número "
       "de núcleos con `spark.cores.max`.",
       f"**spark.driver.memory** y **spark.executor.memory** = {pr['spark_submit']['driver_memory']}: la computadora "
       "tiene 8 GB y Docker 4.31 GiB para los cinco contenedores, así que se dejó margen para HDFS y Windows. En la "
       "prueba de escalabilidad el ejecutor bajó a 512 MB para que cupieran dos workers.",
       f"**spark.sql.shuffle.partitions** = {pr['spark_submit']['spark.sql.shuffle.partitions']}: igual al número de "
       "núcleos. El valor por defecto (200) crea demasiadas tareas pequeñas para este volumen (ver optimización O4).",
       "**spark.sql.adaptive.enabled** = true: AQE (ejecución adaptativa) ajusta el número de particiones y el tipo "
       "de join mientras corre la consulta.",
       "**HDFS**: `hdfs://namenode:8020`, con los contenedores de Spark dentro de la red de HDFS y "
       "`dfs.client.use.datanode.hostname=false` (retos R10 y R13)."])
figura(CAP / "00-05-spark-master-ui.png", "Interfaz web del Spark Master con el worker registrado (2 núcleos, 2 GB).", 15, clave="f_master")
P(f"Durante cada ejecución se midió la memoria real de los contenedores con `docker stats`. Antes de subir la "
  f"memoria de Docker, el pico de las etapas 1 a 4 fue de "
  f"{MEM[MEM.etiqueta.isin(['01_ingesta', '02_plata', '03_oro', '04_sql'])].pico_total_gib.max():.2f} GiB de 3.42 GiB. "
  f"En el entrenamiento de modelos el pico llegó a "
  f"{MEM[(MEM.etiqueta == '05_modelos') & (MEM.limite_vm_gib > 4)].pico_total_gib.iloc[0]:.2f} GiB, más de lo que "
  "cabía antes, como se explica en la sección 2.3.")

H2("2.2 Fragmentos de código clave y consultas optimizadas (Spark SQL, streaming)")
P("Las consultas se hicieron sobre la tabla analítica de Oro, registrada como vista temporal (`trafico`), y "
  "sobre una vista con solo los accidentes (`accidentes`). Se hicieron siete consultas (Tabla {{t_consultas}}). La más compleja "
  "(Q5) usa funciones de ventana: calcula el tiempo medio de cada combinación de clima, superficie y franja "
  "horaria, y la ordena dentro de cada zona con `RANK() OVER (PARTITION BY zona ...)` (Fragmento {{c_q5}}).")
fragmento("src/04_sql.py", '"q5_ranking_peores_condiciones": """', 0, "Consulta Q5: ranking con funciones de ventana", hasta='ORDER BY zona, lugar"""', clave="c_q5")
nombres_q = {"q1_clima_zona": "Q1 Tiempo por clima y zona", "q2_franja_horaria": "Q2 Tiempo por franja horaria",
             "q3_superficie_via": "Q3 Tiempo por superficie de la vía", "q4_congestion": "Q4 Efecto de la congestión",
             "q5_ranking_peores_condiciones": "Q5 Ranking de peores condiciones (ventana)",
             "q6_tasa_accidentes_clima_zona": "Q6 Tasa de accidentes por clima y zona",
             "q7_broadcast_catalogo_clima": "Q7 Join con catálogo de clima (broadcast)"}
tabla("Consultas de Spark SQL.", ["Consulta", "Filas", "Tiempo (s)", "MB leídos", "Join"],
      [[nombres_q[r.consulta], r.filas_resultado, f"{r.segundos:.2f}", f"{r.bytes_leidos_mb:.2f}", r.joins]
       for r in RQ.itertuples()], [7, 1.5, 2, 2, 3.5], fuente="resultados/consultas_sql/resumen_consultas.csv", clave="t_consultas")
P("Los resultados de las consultas se analizan en la sección 3.2. Para mostrar las optimizaciones con evidencia, "
  "cada una se midió antes y después, con 5 repeticiones después de calentar (Tabla {{t_opt}} y Figura {{f_opt}}):")
lista(["**O1 Poda de particiones.** Con la tabla particionada por `Area_Type`, una consulta que filtra "
       "`Area_Type = 'Rural'` solo abre la carpeta de esa zona. El plan (`explain`) lo muestra en la línea "
       "`PartitionFilters: [isnotnull(Area_Type), (Area_Type = Rural)]`.",
       "**O2 cache().** La vista de accidentes, que usan cuatro consultas, se guardó en memoria para no leerla de HDFS cada vez.",
       "**O3 Broadcast join.** Una tabla pequeña (el catálogo de clima, 4 filas) se manda completa a cada ejecutor y "
       "así se evita el shuffle, que es cuando Spark tiene que mover datos entre particiones, lo que hace más lento el proceso.",
       "**O4 shuffle.partitions.** Se comparó el valor por defecto (200 particiones) contra 16 y 4, con y sin AQE."])
filas_o = []
for r in OPT.itertuples():
    det = r.detalle if isinstance(r.detalle, str) else ""
    extra = f"{int(r.archivos_leidos)} archivos, {r.bytes_leidos_mb:.2f} MB" if not pd.isna(getattr(r, "archivos_leidos", float("nan"))) else det
    filas_o.append([r.optimizacion, r.variante.replace("_", " "), f"{r.mediana_s:.3f}", extra if extra else det])
tabla("Optimizaciones: tiempo antes y después (mediana de 5 repeticiones).", ["Optimización", "Variante", "Mediana (s)", "Evidencia"],
      filas_o, [4.2, 4.3, 2, 5.5], tam=8, fuente="resultados/consultas_sql/optimizaciones.csv y resultados/consultas_sql/planes/", clave="t_opt")
figura(FIG / "fig06_optimizaciones_sql.png", "Tiempo de las consultas antes y después de cada optimización. "
       "Fuente: resultados/consultas_sql/optimizaciones.csv.", 14, clave="f_opt")
o1a, o1b = opt("sin_particion"), opt("particionada_area_type")
P(f"El cache bajó el tiempo de las cuatro consultas de {opt('sin_cache').mediana_s:.2f} s a "
  f"{opt('con_cache').mediana_s:.2f} s, y el broadcast join de {opt('sort_merge_join').mediana_s:.2f} s a "
  f"{opt('broadcast_join').mediana_s:.2f} s. El cambio más grande fue el de particiones de shuffle: sin AQE, 200 "
  f"particiones tardaron {opt('200 particiones, AQE=no').mediana_s:.2f} s y 4 particiones "
  f"{opt('4 particiones, AQE=no').mediana_s:.2f} s; con AQE activado, Spark juntó las 200 en 1 tarea y tardó "
  f"{opt('200 particiones, AQE=sí').mediana_s:.2f} s. La poda de particiones redujo lo leído de "
  f"{o1a.bytes_leidos_mb:.2f} MB a {o1b.bytes_leidos_mb:.2f} MB, pero con este volumen la diferencia de tiempo no "
  "es confiable: en dos ejecuciones salió en sentidos opuestos (reto R11). Por eso se volvió a medir con más datos "
  "en la sección 3.1.")
figura(CAP / "04-02-sql-broadcast-join.png", "Plan de la consulta con BroadcastHashJoin en la interfaz SQL de Spark: "
       "la tabla de 4 filas se envía a los ejecutores (BroadcastExchange).", alto_max_cm=17, clave="f_plan")
P("**Streaming (simulación).** Con Spark Structured Streaming se simuló la llegada de llamadas al 911. Un hilo "
  f"productor tomó los {n(ST['filas_enviadas'], 0)} accidentes del conjunto de prueba y los fue dejando en "
  f"{ST['lotes_enviados']} archivos JSON, uno cada {ST['segundos_entre_lotes']} s, en una carpeta de HDFS. La "
  f"consulta lee esa carpeta con `readStream` cada {ST['trigger']}, aplica el modelo final guardado en HDFS y "
  "escribe las predicciones (Fragmento {{c_stream}}). **Es una simulación con archivos**: en producción la fuente sería "
  "Apache Kafka, como propone la capa de velocidad del segundo avance.")
fragmento("src/06_streaming.py", "flujo = (spark.readStream", 3, "Consulta de Structured Streaming", clave="c_stream")
P(f"Las {n(ST['filas_con_prediccion'], 0)} llamadas recibieron predicción. La latencia (desde que el archivo llega "
  f"hasta que se guardan sus predicciones) tuvo una mediana de {ST['latencia_mediana_s']:.2f} s, con un máximo de "
  f"{ST['latencia_max_s']:.2f} s en el primer micro-lote, que incluye el calentamiento (Figura {{f_lat}}). El error de las "
  f"predicciones en streaming (MAE {ST['mae_predicciones_streaming']:.4f} min) es igual al del mismo modelo en "
  "lote, lo que confirma que el modelo se comporta igual en los dos modos.")
figura(FIG / "fig12_streaming_latencia.png", "Latencia y tiempo de procesamiento de cada micro-lote del streaming "
       "simulado. Fuente: resultados/streaming/latencias_microlotes.csv.", 14, clave="f_lat")
figura(CAP / "06-02-streaming-estadisticas.png", "Pestaña Structured Streaming de Spark durante la simulación: "
       "8 micro-lotes completados.", alto_max_cm=15, clave="f_streamui")
P("**Modelos con Spark MLlib.** Para la regresión del tiempo de respuesta se entrenaron tres modelos: Regresión "
  "Lineal (modelo base), Random Forest (muchos árboles de decisión que votan) y Gradient Boosted Trees (árboles "
  "que se entrenan uno tras otro corrigiendo el error del anterior), cada uno con y sin Expected. Los "
  "hiperparámetros (opciones del modelo que no se aprenden de los datos) se ajustaron con `CrossValidator` de 3 "
  "folds: los datos de entrenamiento se dividen en 3 partes y cada combinación se prueba 3 veces. El modelo final "
  "se eligió por el error de la validación cruzada, no por el de prueba (Fragmentos {{c_gbt}} y {{c_cv}}).")
fragmento("src/05_modelos.py", 'est = GBTRegressor(featuresCol="features_arbol"', 4, "Rejilla de hiperparámetros de GBT", clave="c_gbt")
fragmento("src/05_modelos.py", "cv = CrossValidator(estimator=pipe", 2, "Validación cruzada de 3 folds", clave="c_cv")
P(f"El clasificador de `Accident_Occurred` usó Regresión Logística y GBT con **pesos de clase**: como solo el "
  f"{OR['clasificacion']['pct_positivos_train']:.1f} % de las filas son accidentes, cada accidente pesa "
  f"{CI['pesos_clase']['1']:.2f} y cada fila sin accidente {CI['pesos_clase']['0']:.2f}, para que el modelo no "
  "aprenda a decir siempre \"no hay accidente\".")

H2("2.3 Resolución de retos técnicos (rendimiento, cuellos de botella)")
P("Durante el trabajo se registraron 15 retos reales en la bitácora. La Tabla {{t_retos}} resume los más importantes; el "
  "detalle, con la evidencia de cada uno, está en `resultados/bitacora_retos.md` y en `resultados/diagnostico/`.")
tabla("Retos técnicos encontrados y cómo se resolvieron.", ["Reto", "Cómo se notó", "Solución", "Antes → después"], [
    ["R1 Ruta en OneDrive con espacios y acentos", "Revisión del entorno", "Copiar el proyecto a C:\\proyectos (hash verificado)", "—"],
    ["R4 Spark no escribía Parquet en Windows", "HADOOP_HOME and hadoop.home.dir are unset", "Usar el clúster Linux en Docker de las prácticas", "Falla → escribe bien"],
    ["R3 Arranque lento de Spark", "Medición del arranque", "Spark en el clúster", "41.03 s → 4.67 s"],
    ["R9 La primera acción tarda mucho", "inferSchema salía más lento solo por ir primero", "Lecturas de calentamiento; repeticiones alternadas y mediana", "Comparación justa"],
    ["R10 Pausas de 8-10 s al hablar con HDFS", "Log INFO del driver y del NameNode; DNS de 8 s entre redes", "Spark dentro de la red de HDFS y URL hdfs://namenode:8020",
     "Escritura de Bronce 33-41 s → 4.6 s"],
    ["R12 El sistema mató al driver por falta de memoria", "OOMKilled=true; Lost executor (código 137)", ".wslconfig con 4608 MB; CrossValidator con parallelism=1",
     "VM 3.42 → 4.31 GiB; LR en CV 143.30 s (con presión) → 40.79 s"],
    ["R13 El driver no encontraba al ejecutor", "Connection refused a spark-worker", "Una sola red de Docker para Spark (!override)", "Etapa 5 completa"],
    ["R14 Streaming leía cada micro-lote 4 veces", "Pestaña de streaming", "persist() en foreachBatch", "1 lectura por micro-lote"],
    ["R15 El 2.º worker no acelera con 200,000 filas", "Prueba de escalabilidad", "Análisis de etapas: coordinación > cálculo; prueba con 5x",
     f"Con 5x sí ayuda: {T5B:.2f} s (B) → {T5D:.2f} s (D)"],
], [3.8, 3.8, 4.6, 3.8], tam=8, fuente="resultados/bitacora_retos.md", clave="t_retos")
P("El reto más serio fue la memoria (R12). Con la memoria por defecto de Docker (3.42 GiB), el entrenamiento de "
  "Random Forest hizo que el sistema matara al driver y después al ejecutor. Antes de fallar, todo se volvió más "
  "lento sin dar error: la validación cruzada de la regresión lineal tardó 143.30 s en lugar de unos 41 s. Esto es "
  "importante porque la falta de memoria también puede arruinar las mediciones de tiempo sin que nadie lo note. "
  "Por eso cada etapa termina con la marca `[fin] ok`, y el script de ejecución avisa si falta (Figura {{f_mem}}).")
figura(FIG / "fig13_memoria.png", "Pico de memoria de los contenedores en cada etapa, medido con docker stats. "
       "Fuente: resultados/memoria_resumen.csv.", 14, clave="f_mem")

# ------------------------------------------------------------------ 3. RESULTADOS
H1("3. Resultados y Análisis de Datos")
H2("3.1 Métricas de rendimiento del procesamiento (tiempos y escalabilidad)")
P("Para medir la escalabilidad se repitió la misma carga de trabajo con distintos recursos: la limpieza (las reglas "
  "de Plata más las variables de Oro), una consulta pesada (el ranking con ventanas y una agrupación por seis "
  "columnas) y el entrenamiento del clasificador GBT con parámetros fijos (20 iteraciones, profundidad 5). Cada "
  "punto se repitió 3 veces y se usó la mediana; el **speedup** es cuántas veces más rápido es una configuración "
  "comparada con la de 1 núcleo.")
etq = {"A": "A: 1 worker, 1 núcleo", "B": "B: 1 worker, 2 núcleos", "C": "C: 2 workers, 1+1 núcleos", "D": "D: 2 workers, 2+2 núcleos"}
tabla("Escalabilidad por núcleos y workers con el 100 % de los datos (mediana de 3).",
      ["Configuración", "Limpieza (s)", "Consulta (s)", "Entrenamiento (s)", "Total (s)", "Speedup"],
      [[etq[k], f"{r.limpieza_s:.2f}", f"{r.consulta_s:.2f}", f"{r.entrenamiento_s:.2f}", f"{r.total_s:.2f}", f"{SPEED[k]:.2f}"]
       for k, r in med_cfg.iterrows()], [4.8, 2.2, 2.2, 2.8, 2, 2], fuente="resultados/escalabilidad/corridas.csv", clave="t_nucleos")
figura(FIG / "fig10_escalabilidad_nucleos.png", "Tiempo por configuración y speedup comparado con el ideal. "
       "Fuente: resultados/escalabilidad/corridas.csv.", 15.5, clave="f_nucleos")
P(f"Pasar de 1 a 2 núcleos en un worker (B) dio un speedup de {SPEED['B']:.2f}: mejora, pero lejos del ideal de 2. "
  f"Agregar un segundo worker no ayudó: C tuvo {SPEED['C']:.2f} y D, con 4 núcleos, {SPEED['D']:.2f}. Las métricas "
  "por etapa explican por qué (reto R15): la carga tiene 227 etapas y unas 185 duran menos de 0.2 s, porque el GBT "
  "hace 20 iteraciones con varios trabajos pequeños. Con tan pocos datos por etapa, la mayor parte del tiempo se va "
  "en coordinar (repartir y recoger tareas), y eso no se reparte entre núcleos; además, los dos workers están en la "
  "misma computadora, así que el segundo agrega comunicación por red sin dar más capacidad real.")
VOLTXT = []
vb = ESC[ESC.config == "B"].groupby("volumen").agg(filas=("filas_entrada", "first"), total=("total_s", "median"),
                                                     lim=("limpieza_s", "median"), con=("consulta_s", "median"),
                                                     ent=("entrenamiento_s", "median"),
                                                     ps=("poda_sin_particion_s", "median"),
                                                     pp=("poda_particionada_s", "median")).sort_values("filas")
nombres_v = {"v025": "25 %", "v050": "50 %", "v100": "100 %", "v2x": "2x (prueba de carga)", "v5x": "5x (prueba de carga)"}
tabla("Escalabilidad por volumen con la configuración B (mediana de 3).",
      ["Volumen", "Filas", "Limpieza (s)", "Consulta (s)", "Entrenamiento (s)", "Total (s)"],
      [[nombres_v[k], n(int(r.filas), 0), f"{r.lim:.2f}", f"{r.con:.2f}", f"{r.ent:.2f}", f"{r.total:.2f}"]
       for k, r in vb.iterrows()], [4, 2.4, 2.2, 2.2, 2.8, 2.2], fuente="resultados/escalabilidad/corridas.csv", clave="t_volumen")
figura(FIG / "fig11_escalabilidad_volumen.png", "Tiempo según el número de filas de entrada (2x y 5x son una prueba "
       "de carga con datos replicados). Fuente: resultados/escalabilidad/corridas.csv.", 14, clave="f_volumen")
t100, t5 = vb.loc["v100", "total"], vb.loc["v5x", "total"] if "v5x" in vb.index else float("nan")
d5 = ESC[(ESC.config == "D") & (ESC.volumen == "v5x")]
t2 = vb.loc["v2x", "total"]
texto_vol = (f"Con el doble de filas (2x), el tiempo total creció solo {t2 / t100:.1f} veces ({t100:.2f} s → {t2:.2f} s), "
             "porque con pocos datos domina el costo fijo de coordinar las etapas. Con 5 veces más filas creció "
             f"{t5 / t100:.1f} veces ({t100:.2f} s → {t5:.2f} s), casi en proporción a los datos: ahí ya domina el "
             "cálculo, sobre todo en el entrenamiento, que pasó de "
             f"{vb.loc['v100', 'ent']:.2f} s a {vb.loc['v5x', 'ent']:.2f} s (reto R15). ") if t5 == t5 else ""
if len(d5):
    td5 = d5.total_s.median()
    texto_vol += (f"Con 5x también se probó D (2 workers, 4 núcleos): tardó {td5:.2f} s contra {t5:.2f} s de B, "
                  + ("así que con más datos el segundo worker sí empezó a ayudar." if td5 < t5 else
                     "así que el segundo worker tampoco ayudó con más datos en esta computadora."))
P(texto_vol + " Los volúmenes 2x y 5x se hicieron replicando el dataset con identificadores distintos, por lo que "
  "son una prueba de carga y no datos nuevos.")
if vb["ps"].notna().any():
    filas_p = [[nombres_v[k], f"{r.ps:.3f}", f"{r.pp:.3f}"] for k, r in vb.iterrows() if r.ps == r.ps]
    if len(d5):
        filas_p.append(["5x con D", f"{d5.poda_sin_particion_s.median():.3f}", f"{d5.poda_particionada_s.median():.3f}"])
    tabla("Poda de particiones con más volumen: consulta de zona rural (mediana de 5 dentro de cada corrida, mediana de 3 corridas).",
          ["Volumen", "Sin particionar (s)", "Particionada (s)"], filas_p, [6, 4, 4], fuente="resultados/escalabilidad/corridas.csv", clave="t_poda")
    P("Con más datos se vuelve a medir la poda de particiones del reto R11: la tabla particionada solo lee la zona "
      "rural, cerca de una quinta parte de los datos.")

H2("3.2 Hallazgos analíticos clave")
q1 = Q1.set_index(["zona", "clima"])
P("**¿Qué condiciones aumentan más el tiempo de respuesta?** El tipo de zona es lo que más pesa (Figura {{f_q1}}): en zona "
  f"rural el tiempo medio va de {q1.loc[('Rural', 'Clear'), 'tiempo_medio_min']:.2f} min con clima despejado a "
  f"{q1.loc[('Rural', 'Fog'), 'tiempo_medio_min']:.2f} min con niebla, mientras que en zona urbana va de "
  f"{q1.loc[('Urban', 'Clear'), 'tiempo_medio_min']:.2f} a {q1.loc[('Urban', 'Fog'), 'tiempo_medio_min']:.2f} min. "
  "Dentro de cada zona, la niebla y la nieve son los climas más lentos.")
figura(FIG / "fig03_tiempo_clima_zona.png", "Tiempo medio de respuesta por clima y tipo de zona (Q1). "
       "Fuente: resultados/consultas_sql/q1_clima_zona.csv.", 14.5, clave="f_q1")
q3 = Q3.set_index("superficie")
q2 = Q2.set_index(["franja_horaria", "hora_pico"])
P(f"La superficie también importa: con hielo ({q3.loc['Icy', 'tiempo_medio_min']:.2f} min) y nieve "
  f"({q3.loc['Snowy', 'tiempo_medio_min']:.2f} min) el tiempo es unos 2 minutos mayor que con la vía seca "
  f"({q3.loc['Dry', 'tiempo_medio_min']:.2f} min). La hora pico agrega entre 1 y 1.5 minutos (Figura {{f_q23}}). La congestión "
  f"tiene un efecto distinto: la tasa de accidentes sube de {Q4.iloc[0].tasa_accidentes_pct:.2f} % con el índice "
  f"más bajo a {Q4.iloc[3].tasa_accidentes_pct:.2f} % con el más alto, pero el tiempo de respuesta casi no cambia (Figura {{f_q4}}).")
figura(FIG / "fig04_superficie_franja.png", "Tiempo medio por superficie de la vía (Q3) y por franja horaria (Q2). "
       "Fuente: resultados/consultas_sql/.", 15.5, clave="f_q23")
figura(FIG / "fig05_congestion.png", "Tasa de accidentes y tiempo de respuesta según el índice de congestión (Q4); "
       "se usan dos paneles porque son dos medidas distintas. Fuente: resultados/consultas_sql/q4_congestion.csv.", 15.5, clave="f_q4")
top = Q5.sort_values(["zona", "lugar"]).groupby("zona").first()
P("El ranking con funciones de ventana (Q5) señala las peores combinaciones de cada zona: "
  + "; ".join(f"{ {'Rural': 'rural', 'Suburban': 'suburbana', 'Urban': 'urbana'}[z]}: {r.clima}, {r.superficie}, "
              f"{r.franja_horaria} ({r.tiempo_medio_min:.2f} min, {r.accidentes} accidentes)" for z, r in top.iterrows())
  + ". Son las situaciones donde convendría tener unidades cerca de forma preventiva.")
lrc, lrs = mr("LR", "con_expected"), mr("LR", "sin_expected")
tabla("Métricas de los modelos de regresión en el conjunto de prueba.",
      ["Modelo", "Versión", "MAE (min)", "RMSE (min)", "R²", "MAE en CV", "Tiempo CV (s)", "Mejores parámetros"],
      [[r.modelo, str(r.version).replace("_", " "), f"{r.mae:.3f}", f"{r.rmse:.3f}", f"{r.r2:.3f}",
        "" if pd.isna(r.mae_cv) else f"{r.mae_cv:.3f}", "" if pd.isna(r.segundos_cv) else f"{r.segundos_cv:.1f}",
        "" if pd.isna(r.mejores_parametros) else r.mejores_parametros.replace("'", "")] for r in MR.itertuples()],
      [2.8, 2.3, 1.5, 1.6, 1.2, 1.6, 1.7, 3.3], tam=7.5, fuente="resultados/modelos/metricas_regresion.csv", clave="t_reg")
figura(FIG / "fig07_comparacion_modelos.png", "Error medio absoluto (MAE) de cada modelo con y sin Expected, y de usar "
       "Expected como predicción. Fuente: resultados/modelos/metricas_regresion.csv.", 14.5, clave="f_modelos")
P(f"**¿Qué modelo ganó y por cuánto?** El MAE (error medio absoluto) indica cuántos minutos se equivoca el modelo "
  f"en promedio. Ganó la **Regresión Lineal con Expected**, con MAE de {lrc.mae:.2f} min y R² de {lrc.r2:.3f}, por "
  f"poco frente a Random Forest ({mr('RF', 'con_expected').mae:.2f}) y GBT ({mr('GBT', 'con_expected').mae:.2f}). "
  "Que el modelo más sencillo gane sugiere que las relaciones del generador sintético son casi lineales; además, "
  f"la regresión lineal fue la más rápida (validación cruzada en {lrc.segundos_cv:.1f} s contra "
  f"{mr('GBT', 'con_expected').segundos_cv:.1f} s de GBT). Como referencia, predecir siempre el promedio daría un "
  f"MAE de {MEDIA_MAE:.2f} min.")
P(f"**¿Qué pasó con y sin Expected?** Sin Expected, el mejor modelo sigue siendo la Regresión Lineal, con MAE de "
  f"{lrs.mae:.2f} min ({lrs.mae - lrc.mae:.2f} min más). Expected ayuda, pero el modelo no solo la copia: usar "
  f"Expected directamente como predicción tiene un MAE de **{EXP_MAE:.2f} min**. La razón se ve en la Figura {{f_sesgo}}: "
  "Expected casi no cambia entre zonas, y en la zona rural se queda muy por debajo del tiempo real.")
imp_s = IR[(IR.modelo == "GBT") & (IR.version == "sin_expected")].head(3)
P("Las variables más importantes para Random Forest y GBT sin Expected (Figura {{f_imp}}) fueron "
  + ", ".join(f"{r.variable} ({r.importancia:.2f})" for r in imp_s.itertuples())
  + ", lo que coincide con las consultas: la zona domina el tiempo de respuesta.")
figura(FIG / "fig08_importancia_variables.png", "Importancia de variables de Random Forest y GBT sin Expected. "
       "Fuente: resultados/modelos/importancia_variables_regresion.csv.", 15.5, clave="f_imp")
sz = SR[(SR.subgrupo == "Area_Type") & (SR.modelo == SR.modelo.unique()[0])].set_index("valor")
P(f"**¿Hay diferencias entre zonas (sesgo)?** El error del modelo final es parecido en las tres zonas: "
  f"{sz.loc['Urban', 'mae_modelo_min']:.2f} min en urbana, {sz.loc['Suburban', 'mae_modelo_min']:.2f} en suburbana y "
  f"{sz.loc['Rural', 'mae_modelo_min']:.2f} en rural (Figura {{f_sesgo}}). La diferencia máxima es de "
  f"{sz.mae_modelo_min.max() - sz.mae_modelo_min.min():.2f} min, así que ningún grupo queda claramente peor "
  f"atendido. En cambio, Expected se equivoca por {sz.loc['Rural', 'mae_expected_min']:.2f} min en zona rural. Por clima, "
  f"el MAE va de {SR[(SR.subgrupo == 'Weather') & (SR.modelo == SR.modelo.unique()[0])].mae_modelo_min.min():.2f} a "
  f"{SR[(SR.subgrupo == 'Weather') & (SR.modelo == SR.modelo.unique()[0])].mae_modelo_min.max():.2f} min, y por franja "
  f"horaria de {SR[(SR.subgrupo == 'franja_horaria') & (SR.modelo == SR.modelo.unique()[0])].mae_modelo_min.min():.2f} a "
  f"{SR[(SR.subgrupo == 'franja_horaria') & (SR.modelo == SR.modelo.unique()[0])].mae_modelo_min.max():.2f} min.")
figura(FIG / "fig09_sesgo_zona.png", "Error por tipo de zona del modelo final, del modelo sin Expected y de Expected. "
       "Fuente: resultados/modelos/sesgo_regresion.csv.", 14.5, clave="f_sesgo")
lg, gb = MC.loc["LogReg"], MC.loc["GBT"]
tabla("Métricas del clasificador de ocurrencia de accidentes (conjunto de prueba, umbral 0.5).",
      ["Modelo", "AUC ROC", "AUC PR", "Precisión", "Recall", "F1", "Accuracy"],
      [["Regresión logística", f"{lg.auc_roc:.3f}", f"{lg.auc_pr:.3f}", f"{lg.precision:.3f}", f"{lg.recall:.3f}", f"{lg.f1:.3f}", f"{lg.accuracy:.3f}"],
       ["GBT", f"{gb.auc_roc:.3f}", f"{gb.auc_pr:.3f}", f"{gb.precision:.3f}", f"{gb.recall:.3f}", f"{gb.f1:.3f}", f"{gb.accuracy:.3f}"]],
      [3.6, 2, 2, 2, 2, 2, 2.4], fuente="resultados/modelos/metricas_clasificacion.csv", clave="t_clf")
P(f"El clasificador es débil. Detecta unos 2 de cada 3 accidentes (recall de {lg.recall:.2f}), pero solo "
  f"{lg.precision * 100:.1f} % de sus alertas son accidentes reales ({n(int(lg.fp), 0)} falsas alarmas en prueba). Su "
  f"accuracy ({lg.accuracy:.2f}) es menor que la de predecir siempre \"sin accidente\" ({CI['accuracy_de_predecir_siempre_0']:.2f}), "
  "por eso no se reporta solo esa métrica. La variable más importante del GBT fue `Congestion_Index`, la misma que "
  "se marcó con posible causalidad inversa en la revisión de fuga.")
P("**¿Qué significa para el despacho de emergencias?** Siguiendo la estrategia de intervención del segundo avance:")
lista(["**Ubicación preventiva de unidades:** las zonas rurales con niebla, nieve o hielo son donde el tiempo crece "
       "más; ahí conviene colocar unidades antes de que ocurran los incidentes.",
       f"**Priorización de despachos:** el modelo estima el tiempo con un error de unos {lrc.mae:.1f} minutos, mucho "
       f"mejor que la estimación actual ({EXP_MAE:.1f} min), así que puede servir para ordenar incidentes simultáneos "
       "junto con la prioridad.",
       "**Avisos por condiciones de riesgo:** el clasificador no es lo bastante preciso para dar alertas automáticas, "
       "pero su recall sirve como señal de apoyo en horas de mucha congestión.",
       "**Equidad:** el error es parecido entre zonas, lo que cumple con la revisión de sesgo del marco ético."])
P("**Limitación importante:** los datos son sintéticos. Las relaciones encontradas reflejan las reglas con las que "
  "se generó el dataset y **no prueban causas reales**. Antes de usar el modelo habría que validarlo con datos "
  "reales (etapa 2 de la estrategia de intervención).")

H2("3.3 Visualización de datos y dashboard para la toma de decisiones")
P("El dashboard se hizo en Streamlit y funciona como la **capa de servicio** de la arquitectura por lotes "
  "inspirada en Lambda del segundo avance. Spark calcula los resultados en el clúster y los deja como archivos "
  "pequeños, y el dashboard solo los consulta, sin ejecutar Spark. Para el formulario, Spark calculó por lotes "
  f"las predicciones del modelo final sin Expected para {n(SV['casos'], 0)} combinaciones de condiciones (3 zonas × "
  "4 climas × 5 superficies × 24 horas × 5 niveles de congestión × 3 prioridades). Las demás variables toman el "
  "valor típico de los accidentes de la misma zona y clima. Se usó la versión sin Expected para que el operador "
  "solo elija condiciones que conocería en una llamada real.")
P("El dashboard tiene cinco partes: indicadores principales (KPI), tiempos por condición, comparación de modelos, "
  "error por subgrupo y un formulario para estimar el tiempo de respuesta (Figuras {{07_01_dashboard_kpi}} a {{07_05_dashboard_formulario_rural}}).")
for archivo, titulo in [("07-01-dashboard-kpi", "Dashboard: indicadores principales y tiempos por condición."),
                        ("07-02-dashboard-modelos", "Dashboard: comparación de modelos."),
                        ("07-03-dashboard-sesgo", "Dashboard: error por subgrupo (revisión de sesgo)."),
                        ("07-04-dashboard-formulario", "Dashboard: formulario para estimar el tiempo de respuesta "
                                                       "(predicciones precalculadas por Spark)."),
                        ("07-05-dashboard-formulario-rural", "Dashboard: el mismo formulario con zona rural, niebla, hielo y hora pico.")]:
    ruta = CAP / f"{archivo}.png"
    if ruta.exists():
        figura(ruta, titulo, 15.5, clave=archivo.replace("-", "_"))
    else:
        P(f"[Insertar captura del dashboard: {titulo}]")

# ------------------------------------------------------------------ CONCLUSIONES
H1("Conclusiones")
P(f"Se construyó y ejecutó un pipeline completo de Big Data sobre un clúster Spark Standalone con HDFS en Docker: "
  f"ingesta a Bronce, limpieza a Plata ({n(RP['filas_plata'], 0)} filas), variables y conjuntos de modelado en Oro, "
  "siete consultas con Spark SQL, una simulación de streaming, ocho modelos de MLlib y un dashboard.")
lista([f"**Criterio de éxito del segundo avance: se cumplió en parte.** El criterio pedía un MAE menor que el de "
       "la regresión lineal y menor que el de Expected, y un desempeño parecido entre zonas. El modelo final tiene un "
       f"MAE de {CE['mae_modelo_final']:.2f} min, mucho menor que el de Expected ({CE['mae_expected_como_prediccion']:.2f} min), "
       f"y la versión sin Expected ({CE['mae_modelo_final_sin_expected']:.2f} min) también lo cumple. El error entre zonas "
       "es parecido. Pero el modelo ganador fue la propia regresión lineal: Random Forest y GBT no la superaron, así "
       "que la parte de \"mejor que la regresión lineal\" no se cumple en sentido estricto.",
       "**El dataset no estaba limpio:** tenía nulos, duplicados, texto mal escrito y un código de error en la velocidad. "
       "Esto se detectó y se corrigió con reglas medibles.",
       "**Las optimizaciones de Spark funcionaron**, sobre todo ajustar las particiones de shuffle y usar AQE. "
       "La poda de particiones redujo un 80 % lo leído.",
       f"**La escalabilidad depende del volumen:** con 200,000 filas, 2 núcleos mejoran el tiempo (speedup {SPEED['B']:.2f}), "
       "pero un segundo worker no, porque domina el costo de coordinar. Con 5 veces más datos (prueba de carga), el "
       f"segundo worker sí ayudó: {T5B:.2f} s con B contra {T5D:.2f} s con D ({T5B / T5D:.2f} veces más rápido). Como todo "
       "corre en una sola computadora, esto es paralelismo y no distribución real entre equipos.",
       "**Los retos de entorno** (memoria, redes de Docker y Windows) consumieron buena parte del trabajo y quedaron "
       "documentados con evidencia."])
P("**Siguientes pasos.** Hacia el hito H4 (28/11/2026, modelo final seleccionado): probar umbrales del "
  "clasificador para reducir falsas alarmas, revisar la variable de congestión con un modelo que la excluya y "
  "documentar la selección del modelo final. Hacia la entrega final (04/12/2026): pulir el dashboard, preparar la "
  "presentación y entregar el documento final con el código en GitHub.")

# ------------------------------------------------------------------ FUENTES
H1("Fuentes de información")
for ref in [
    "Amdahl, G. M. (1967). Validity of the single processor approach to achieving large scale computing capabilities. "
    "*AFIPS Conference Proceedings, 30*, 483-485. https://doi.org/10.1145/1465482.1465560",
    "Apache Software Foundation. (s.f.-a). *Apache Cassandra documentation*. https://cassandra.apache.org/doc/latest/",
    "Apache Software Foundation. (s.f.-b). *Apache Kafka documentation*. https://kafka.apache.org/documentation/",
    "Apache Software Foundation. (s.f.-c). *Apache Parquet documentation*. https://parquet.apache.org/docs/",
    "Apache Software Foundation. (s.f.-d). *HDFS architecture*. Apache Hadoop 3.3.6. "
    "https://hadoop.apache.org/docs/r3.3.6/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html",
    "Apache Software Foundation. (s.f.-e). *Machine learning library (MLlib) guide*. Apache Spark 3.5. "
    "https://spark.apache.org/docs/3.5.0/ml-guide.html",
    "Apache Software Foundation. (s.f.-f). *Performance tuning*. Spark SQL guide, Apache Spark 3.5. "
    "https://spark.apache.org/docs/3.5.0/sql-performance-tuning.html",
    "Apache Software Foundation. (s.f.-g). *Spark standalone mode*. Apache Spark 3.5. "
    "https://spark.apache.org/docs/3.5.0/spark-standalone.html",
    "Apache Software Foundation. (s.f.-h). *Structured Streaming programming guide*. Apache Spark 3.5. "
    "https://spark.apache.org/docs/3.5.0/structured-streaming-programming-guide.html",
    "Armbrust, M., Xin, R. S., Lian, C., Huai, Y., Liu, D., Bradley, J. K., Meng, X., Kaftan, T., Franklin, M. J., "
    "Ghodsi, A., & Zaharia, M. (2015). Spark SQL: Relational data processing in Spark. *Proceedings of the 2015 ACM "
    "SIGMOD International Conference on Management of Data*, 1383-1394. https://doi.org/10.1145/2723372.2742797",
    "Breiman, L. (2001). Random forests. *Machine Learning, 45*(1), 5-32. https://doi.org/10.1023/A:1010933404324",
    "Chapman, P., Clinton, J., Kerber, R., Khabaza, T., Reinartz, T., Shearer, C., & Wirth, R. (2000). *CRISP-DM 1.0: "
    "Step-by-step data mining guide*. SPSS.",
    "Databricks. (s.f.). *What is a medallion architecture?* https://www.databricks.com/glossary/medallion-architecture",
    "Docker Inc. (s.f.). *Merge Compose files*. Docker documentation. https://docs.docker.com/compose/how-tos/multiple-compose-files/merge/",
    "Friedman, J. H. (2001). Greedy function approximation: A gradient boosting machine. *The Annals of Statistics, 29*(5), "
    "1189-1232. https://doi.org/10.1214/aos/1013203451",
    "Ihab, R. (2026). *Emergency Dispatch & Traffic Physics Dataset* [Conjunto de datos]. Kaggle. "
    "https://www.kaggle.com/datasets/razanihababdellatif/emergency-dispatch-and-traffic-physics-dataset",
    "Marz, N., & Warren, J. (2015). *Big Data: Principles and best practices of scalable realtime data systems*. Manning.",
    "Microsoft. (s.f.). *Advanced settings configuration in WSL*. Microsoft Learn. https://learn.microsoft.com/windows/wsl/wsl-config",
    "Schwaber, K., & Sutherland, J. (2020). *La Guía de Scrum*. https://scrumguides.org",
    "Streamlit. (s.f.). *Streamlit documentation*. https://docs.streamlit.io",
    "Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., Meng, X., Rosen, J., Venkataraman, S., "
    "Franklin, M. J., Ghodsi, A., Gonzalez, J., Shenker, S., & Stoica, I. (2016). Apache Spark: A unified engine for big "
    "data processing. *Communications of the ACM, 59*(11), 56-65. https://doi.org/10.1145/2934664",
]:
    p = doc.add_paragraph(); p.paragraph_format.left_indent = Cm(1.27); p.paragraph_format.first_line_indent = Cm(-1.27)
    for parte in re.split(r"(\*.+?\*)", ref):
        if parte:
            r = p.add_run(parte[1:-1] if parte.startswith("*") else parte); r.italic = parte.startswith("*")

# ------------------------------------------------------------------ ANEXO
H1("Anexo A. Diccionario de datos")
tabla("Diccionario de datos de la capa Bronce.", ["Columna", "Tipo", "Fuente", "Descripción", "Ejemplo", "% nulos"],
      [[r.columna, r.tipo_spark, str(r.fuente).replace("_", " "), r.descripcion, str(r.ejemplo)[:22], f"{r.pct_nulos:.2f}"]
       for r in DIC.itertuples()], [3.6, 1.6, 2.2, 5.4, 2.2, 1.2], tam=7, fuente="resultados/diccionario_datos.csv", clave="t_dicc")

# ajustes finales: actualizar campos al abrir (índice y números de página)
s = doc.settings.element; uf = OxmlElement("w:updateFields"); uf.set(qn("w:val"), "true"); s.append(uf)
SALIDA.parent.mkdir(exist_ok=True)
doc.save(SALIDA)
MAPA_REF.write_text(json.dumps(REF, indent=1), encoding="utf-8")
usadas = set(re.findall(r"\{\{(\w+)\}\}", Path(__file__).read_text(encoding="utf-8")))
print("referencias sin destino:", sorted(usadas - set(REF)))
print("reporte:", SALIDA, "| figuras:", CONT["fig"], "| tablas:", CONT["tab"], "| fragmentos:", CONT["cod"])
