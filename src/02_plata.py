"""Etapa 2. Plata: Bronce -> datos limpios, particionados por Area_Type.

Reglas (cada una reporta cuántos registros afectó en resultados/limpieza_reglas.csv):
  L1 duplicados exactos -> se eliminan
  L2 texto de Weather con espacios y mayúsculas distintas ('Rain ', ' RAIN', 'rain') -> se normaliza
  L3 Recorded_Speed_kmh imposible (> 250 km/h, p. ej. 999 = código de error del sensor) -> nulo e imputación
  L4 rangos válidos (hora 0-23, mes 1-12, velocidades >= 0, etc.) -> se eliminan las filas fuera de rango
  L5 consistencia (hora/fecha/día contra Timestamp; accidente contra tiempo, severidad y prioridad) -> se eliminan
  L6 nulos: numéricas con Imputer (mediana) + columna indicadora; categóricas con 'Desconocido';
     filas sin variable objetivo se eliminan
  L7 atípicos del tiempo de respuesta (IQR, solo filas con accidente) -> se MARCAN, no se borran
Además: PRUEBA con 5 % de nulos inyectados en una copia, para demostrar la estrategia L6.

Ejecutar:  bash scripts/ejecutar.sh src/02_plata.py
"""
from pyspark.ml.feature import Imputer
from pyspark.sql import functions as F

from utils_tiempo import BRONCE, PLATA, SEED, cerrar, crear_spark, guardar_csv, guardar_json, medir

S = "02_plata"
OBJETIVO = "Actual_Response_Time_min"
VEL_MAX = 250.0

RANGOS = {  # columna -> (mínimo, máximo) válidos (None = sin límite)
    "Hour": (0, 23), "Month": (1, 12), "Is_Holiday": (0, 1), "Speed_Limit_kmh": (1, 200),
    "Visibility_m": (0, None), "Congestion_Index": (0, 100), "Driver_Age": (16, 100),
    "Driver_Experience_yrs": (0, None), "Vehicle_Age_yrs": (0, None), "Recorded_Speed_kmh": (0, VEL_MAX),
    "Baseline_Expected_Response_Time_min": (0.01, None), "Accident_Occurred": (0, 1),
    "Vehicles_Involved": (0, None), OBJETIVO: (0, None), "Road_Closure_Duration_min": (0, None),
}


def condicion_rango(c, lo, hi):
    """True si el valor está fuera de rango (los nulos no cuentan: se tratan en L6)."""
    cond = F.lit(False)
    if lo is not None:
        cond = cond | (F.col(c) < lo)
    if hi is not None:
        cond = cond | (F.col(c) > hi)
    return F.coalesce(cond, F.lit(False))


def consistencia():
    return {
        "hora_vs_timestamp": F.hour("Timestamp") != F.col("Hour"),
        "fecha_vs_timestamp": F.to_date("Timestamp") != F.col("Date"),
        "mes_vs_fecha": F.month("Date") != F.col("Month"),
        "dia_semana_vs_fecha": F.date_format("Date", "EEEE") != F.col("Day_of_Week"),
        "experiencia_mayor_que_edad_menos_16": F.col("Driver_Experience_yrs") > F.col("Driver_Age") - 16,
        "sin_accidente_con_tiempo": (F.col("Accident_Occurred") == 0) & (F.col(OBJETIVO) != 0),
        "accidente_sin_tiempo": (F.col("Accident_Occurred") == 1) & (F.col(OBJETIVO) <= 0),
        "sin_accidente_con_severidad": (F.col("Accident_Occurred") == 0) & (F.col("Accident_Severity") != "No Accident"),
        "accidente_sin_prioridad": (F.col("Accident_Occurred") == 1) & (F.col("Dispatch_Priority") == "N/A"),
    }


def estrategia_nulos(df, numericas, categoricas, objetivo):
    """Estrategia de nulos (L6). Devuelve (df_limpio, reporte)."""
    rep = {"filas_entrada": df.count()}
    rep["nulos_antes"] = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                                    for c in numericas + categoricas + [objetivo]]).first().asDict()
    df = df.filter(F.col(objetivo).isNotNull())                      # 1) sin objetivo -> fuera
    rep["filas_eliminadas_sin_objetivo"] = rep["filas_entrada"] - df.count()
    for c in numericas:                                              # 2) indicador de imputación
        df = df.withColumn(f"{c}_imputado", F.col(c).isNull().cast("int"))
    imp = Imputer(strategy="median", inputCols=numericas, outputCols=numericas)   # 3) mediana
    modelo = imp.fit(df)
    rep["medianas"] = {c: float(v) for c, v in modelo.surrogateDF.first().asDict().items()}
    df = modelo.transform(df)
    for c in categoricas:                                            # 4) categóricas -> 'Desconocido'
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit("Desconocido")))
    rep["nulos_despues"] = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                                      for c in numericas + categoricas + [objetivo]]).first().asDict()
    rep["filas_salida"] = df.count()
    return df, rep


def prueba_nulos_inyectados(spark, df):
    """PRUEBA (no forma parte de Plata): copia con 5 % de nulos inyectados al azar (seed=42)."""
    num = ["Congestion_Index", "Recorded_Speed_kmh", "Visibility_m"]
    cat = ["Weather", "Road_Condition"]
    base = df.select("Record_ID", *num, *cat, OBJETIVO).withColumn("_fila", F.monotonically_increasing_id())
    sucia = base
    for i, c in enumerate(num + cat + [OBJETIVO]):
        sucia = sucia.withColumn(c, F.when(F.rand(SEED + i) < 0.05, F.lit(None)).otherwise(F.col(c)))
    sucia = sucia.cache()
    limpia, rep = estrategia_nulos(sucia, num, cat, OBJETIVO)
    # ¿Qué tan lejos quedaron los valores imputados de los reales?
    comp = limpia.join(base.select("_fila", *[F.col(c).alias(f"real_{c}") for c in num]), "_fila")
    err = {}
    for c in num:
        m = comp.filter(F.col(f"{c}_imputado") == 1).agg(
            F.count("*").alias("n"), F.avg(F.abs(F.col(c) - F.col(f"real_{c}"))).alias("mae"),
            F.stddev(F.col(f"real_{c}")).alias("sd_real")).first()
        err[c] = {"valores_imputados": m["n"], "error_medio_absoluto": round(m["mae"] or 0, 3),
                  "desviacion_estandar_real": round(m["sd_real"] or 0, 3)}
    rep["error_imputacion_vs_valor_real"] = err
    rep["categoricas_desconocido"] = {c: limpia.filter(F.col(c) == "Desconocido").count() for c in cat}
    rep["es_prueba"] = True
    rep["descripcion"] = ("Copia de prueba con 5 % de nulos inyectados al azar en 3 numéricas, 2 categóricas y la "
                          "variable objetivo. No se guarda en Plata; solo demuestra que la estrategia funciona.")
    sucia.unpersist()
    return rep


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark(S)
    with medir(S, "calentamiento_jvm", registrar=False):
        for _ in range(2):
            spark.read.parquet(BRONCE).write.format("noop").mode("overwrite").save()

    reglas = []
    with medir(S, "lectura_bronce") as m:
        df = spark.read.parquet(BRONCE).drop("fecha_ingesta", "archivo_origen")
        n0 = df.count(); m["filas"] = n0

    with medir(S, "limpieza_reglas") as m:
        # L1 duplicados exactos
        df1 = df.dropDuplicates()
        n1 = df1.count()
        ids_rep = df1.groupBy("Record_ID").count().filter("count > 1").count()
        reglas.append({"regla": "L1", "descripcion": "Filas duplicadas exactas (mismo Record_ID y mismos valores)",
                       "registros_afectados": n0 - n1, "accion": "Eliminar la copia",
                       "nota": f"Record_ID repetidos con valores distintos después de quitar duplicados: {ids_rep}"})

        # L2 normalizar Weather
        weather_norm = F.initcap(F.lower(F.trim(F.col("Weather"))))
        n_l2 = df1.filter(F.col("Weather") != weather_norm).count()
        variantes = [r[0] for r in df1.filter(F.col("Weather") != weather_norm).select("Weather").distinct().collect()]
        df2 = df1.withColumn("Weather", weather_norm)
        cats_texto = ["Day_of_Week", "Time_of_Day", "Area_Type", "Road_Type", "Intersection_Type", "Road_Condition",
                      "Vehicle_Type", "Collision_Type", "Accident_Severity", "Dispatch_Priority"]
        otros = df2.select([F.sum((F.col(c) != F.trim(F.col(c))).cast("int")).alias(c) for c in cats_texto]).first().asDict()
        reglas.append({"regla": "L2", "descripcion": "Texto de Weather escrito distinto: " + " | ".join(repr(v) for v in variantes),
                       "registros_afectados": n_l2, "accion": "Quitar espacios y unificar mayúsculas (trim + initcap)",
                       "nota": f"Otras categóricas con espacios sobrantes: {sum(otros.values())}"})

        # L3 velocidad imposible -> nulo
        n_999 = df2.filter(F.col("Recorded_Speed_kmh") == 999).count()
        n_l3 = df2.filter(F.col("Recorded_Speed_kmh") > VEL_MAX).count()
        df3 = df2.withColumn("Recorded_Speed_kmh", F.when(F.col("Recorded_Speed_kmh") > VEL_MAX, F.lit(None))
                             .otherwise(F.col("Recorded_Speed_kmh")))
        reglas.append({"regla": "L3", "descripcion": f"Recorded_Speed_kmh mayor que {VEL_MAX:.0f} km/h (valor 999 = código de error)",
                       "registros_afectados": n_l3, "accion": "Convertir a nulo y luego imputar con la mediana (L6)",
                       "nota": f"Registros con exactamente 999: {n_999}"})

        # L4 rangos
        fuera = {c: df3.filter(condicion_rango(c, lo, hi)).count() for c, (lo, hi) in RANGOS.items()}
        cond_total = F.lit(False)
        for c, (lo, hi) in RANGOS.items():
            cond_total = cond_total | condicion_rango(c, lo, hi)
        df4 = df3.filter(~cond_total)
        n_l4 = n1 - df4.count()
        reglas.append({"regla": "L4", "descripcion": "Valores fuera de rango válido en " + str(len(RANGOS)) + " columnas",
                       "registros_afectados": n_l4, "accion": "Eliminar la fila",
                       "nota": "; ".join(f"{c}={v}" for c, v in fuera.items())})

        # L5 consistencia
        CONSISTENCIA = consistencia()
        incons = {k: df4.filter(F.coalesce(v, F.lit(False))).count() for k, v in CONSISTENCIA.items()}
        cond_inc = F.lit(False)
        for v in CONSISTENCIA.values():
            cond_inc = cond_inc | F.coalesce(v, F.lit(False))
        df5 = df4.filter(~cond_inc)
        n5 = df5.count()
        reglas.append({"regla": "L5", "descripcion": "Inconsistencias entre columnas (" + str(len(CONSISTENCIA)) + " revisiones)",
                       "registros_afectados": df4.count() - n5, "accion": "Eliminar la fila",
                       "nota": "; ".join(f"{k}={v}" for k, v in incons.items())})
        m["filas"] = n5

    # L6 nulos (datos reales)
    with medir(S, "estrategia_nulos") as m:
        num_nulos = ["Visibility_m", "Driver_Experience_yrs", "Recorded_Speed_kmh"]
        cat_todas = [c for c, t in df5.dtypes if t == "string" and c != "Record_ID"]
        df6, rep_nulos = estrategia_nulos(df5, num_nulos, cat_todas, OBJETIVO)
        m["filas"] = rep_nulos["filas_salida"]
    reglas.append({"regla": "L6", "descripcion": "Valores nulos: " + ", ".join(
        f"{c}={v}" for c, v in rep_nulos["nulos_antes"].items() if v),
        "registros_afectados": sum(v for v in rep_nulos["nulos_antes"].values()),
        "accion": "Numéricas: mediana (Imputer) + columna indicadora; categóricas: 'Desconocido'; sin objetivo: eliminar",
        "nota": "Medianas: " + ", ".join(f"{c}={v:.2f}" for c, v in rep_nulos["medianas"].items())})
    rep_nulos["es_prueba"] = False
    rep_nulos["nota"] = ("Las medianas se calcularon con todas las filas de Plata (antes de dividir en entrenamiento y "
                         "prueba). Como es un solo valor por columna, su efecto en la evaluación es mínimo.")

    # L7 atípicos IQR del tiempo de respuesta (solo con accidente)
    with medir(S, "atipicos_iqr") as m:
        q1, q3 = df6.filter("Accident_Occurred = 1").approxQuantile(OBJETIVO, [0.25, 0.75], 0.0)
        iqr = q3 - q1
        lim_inf, lim_sup = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        df7 = df6.withColumn("rt_atipico_iqr", ((F.col("Accident_Occurred") == 1) &
                                                ((F.col(OBJETIVO) < lim_inf) | (F.col(OBJETIVO) > lim_sup))).cast("int"))
        n_at = df7.filter("rt_atipico_iqr = 1").count()
        n_acc = df7.filter("Accident_Occurred = 1").count()
        m["filas"] = n_at
    reglas.append({"regla": "L7", "descripcion": f"Atípicos de {OBJETIVO} por IQR (solo {n_acc} filas con accidente)",
                   "registros_afectados": n_at, "accion": "Marcar en la columna rt_atipico_iqr (no se eliminan)",
                   "nota": f"Q1={q1:.2f}, Q3={q3:.2f}, IQR={iqr:.2f}, límites=[{lim_inf:.2f}, {lim_sup:.2f}] min"})

    # Escritura de Plata particionada por Area_Type
    with medir(S, "escritura_plata_particionada") as m:
        df7.repartition("Area_Type").write.mode("overwrite").partitionBy("Area_Type").parquet(PLATA)
    plata = spark.read.parquet(PLATA)
    n_final = plata.count()
    por_zona = {r["Area_Type"]: r["count"] for r in plata.groupBy("Area_Type").count().collect()}
    reglas.append({"regla": "RESUMEN", "descripcion": "Filas en Bronce -> filas en Plata",
                   "registros_afectados": n0 - n_final, "accion": f"{n0} -> {n_final}",
                   "nota": "Por zona: " + ", ".join(f"{k}={v}" for k, v in sorted(por_zona.items()))})
    guardar_csv(reglas, "limpieza_reglas.csv")
    guardar_json(rep_nulos, "nulos_estrategia_datos_reales.json")
    guardar_json({"filas_bronce": n0, "filas_plata": n_final, "columnas_plata": len(plata.columns),
                  "columnas": plata.dtypes, "particiones_area_type": por_zona,
                  "filas_con_accidente": plata.filter("Accident_Occurred = 1").count(),
                  "iqr_tiempo_respuesta": {"q1": q1, "q3": q3, "iqr": iqr, "limite_inferior": lim_inf,
                                           "limite_superior": lim_sup, "atipicos": n_at},
                  "ruta": PLATA}, "resumen_plata.json")

    # Prueba con nulos inyectados (copia, no se guarda)
    with medir(S, "prueba_nulos_inyectados_5pct"):
        rep_prueba = prueba_nulos_inyectados(spark, plata)
    guardar_json(rep_prueba, "prueba_nulos_inyectados.json")

    for r in reglas:
        print(f"{r['regla']}: {r['registros_afectados']} | {r['descripcion'][:90]} | {r['nota'][:150]}")
    print("PRUEBA nulos antes:", rep_prueba["nulos_antes"])
    print("PRUEBA nulos despues:", rep_prueba["nulos_despues"], "| eliminadas sin objetivo:",
          rep_prueba["filas_eliminadas_sin_objetivo"])
    print("PRUEBA error imputación:", rep_prueba["error_imputacion_vs_valor_real"])
    cerrar(spark, S)


if __name__ == "__main__":
    main()
