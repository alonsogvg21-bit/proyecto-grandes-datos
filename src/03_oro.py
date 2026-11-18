"""Etapa 3. Oro: variables derivadas, revisión de fuga de datos, codificación y división 80/20.

Salidas en HDFS (/bigdata/proyecto/oro):
  analitica/            todas las filas de Plata + variables derivadas (particionado por Area_Type) -> Spark SQL
  regresion_{train,test}       filas con accidente (objetivo: Actual_Response_Time_min)
  clasificacion_{train,test}   todas las filas (objetivo: Accident_Occurred), división estratificada
  preprocesamiento_*          Pipeline de codificación ajustado SOLO con entrenamiento
Salidas pequeñas en resultados/: fuga_datos.csv, fuga_evidencia_*.csv, oro_resumen.json, oro_variables.csv

Ejecutar:  bash scripts/ejecutar.sh src/03_oro.py
"""
from pyspark.ml import Pipeline
from pyspark.sql import functions as F

import features as FT
from utils_tiempo import ORO, PLATA, SEED, cerrar, crear_spark, guardar_csv, guardar_json, medir

S = "03_oro"

# ---- Revisión de fuga de datos, columna por columna
# disponible: cuándo se conoce el dato en un sistema real de despacho
FUGA = [
    ("Record_ID", "Identificador", "No", "No", "Es un identificador; no describe condiciones."),
    ("Timestamp", "Antes del despacho", "No (se usan Hour, Month, día)", "No (se usan Hour, Month, día)", "Se usan sus partes; el valor completo identifica la fila."),
    ("Date", "Antes del despacho", "No", "No", "Igual que Timestamp."),
    ("Hour", "Antes del despacho", "Sí", "Sí", "Se conoce al recibir la llamada."),
    ("Month", "Antes del despacho", "Sí", "Sí", "Se conoce al recibir la llamada."),
    ("Day_of_Week", "Antes del despacho", "Sí", "Sí", "Se conoce al recibir la llamada."),
    ("Time_of_Day", "Antes del despacho", "Sí", "Sí", "Franja que trae el dataset."),
    ("Is_Holiday", "Antes del despacho", "Sí", "Sí", "Calendario."),
    ("Area_Type", "Antes del despacho", "Sí", "Sí", "Ubicación del incidente o del tramo."),
    ("Road_Type", "Antes del despacho", "Sí", "Sí", "Catálogo vial."),
    ("Intersection_Type", "Antes del despacho", "Sí", "Sí", "Catálogo vial."),
    ("Speed_Limit_kmh", "Antes del despacho", "Sí", "Sí", "Catálogo vial."),
    ("Weather", "Antes del despacho", "Sí", "Sí", "Servicio meteorológico."),
    ("Road_Condition", "Antes del despacho", "Sí", "Sí", "Sensores o reportes de la vía."),
    ("Visibility_m", "Antes del despacho", "Sí", "Sí", "Servicio meteorológico."),
    ("Congestion_Index", "Antes del despacho (sensores)", "Sí", "Sí (revisar)", "Se mide en tiempo real; ver evidencia: un accidente también podría causar congestión."),
    ("Recorded_Speed_kmh", "Antes del despacho (sensores)", "Sí", "Sí (revisar)", "Velocidad medida en el punto; ver evidencia por clase."),
    ("Vehicle_Type", "Parcial", "Sí", "Sí", "Del vehículo registrado; en un despacho real solo si quien llama lo reporta."),
    ("Driver_Age", "Parcial", "Sí", "Sí", "Igual que Vehicle_Type."),
    ("Driver_Experience_yrs", "Parcial", "Sí", "Sí", "Igual que Vehicle_Type."),
    ("Vehicle_Age_yrs", "Parcial", "Sí", "Sí", "Igual que Vehicle_Type."),
    ("Baseline_Expected_Response_Time_min", "Al despachar (estimación)", "Dos versiones: con y sin", "No", "Muy relacionada con el objetivo (riesgo de fuga, segundo avance). Sin despacho no aplica para clasificar."),
    ("Accident_Occurred", "Después del evento", "No (siempre vale 1)", "OBJETIVO", "Variable objetivo del clasificador."),
    ("Collision_Type", "Al despachar (lo reporta la llamada)", "Sí", "No", "Solo existe si hubo accidente: en el clasificador sería fuga."),
    ("Vehicles_Involved", "Al despachar (lo reporta la llamada)", "Sí", "No", "Solo existe si hubo accidente."),
    ("Dispatch_Priority", "Al despachar (la asigna el operador)", "Sí", "No", "Solo existe si hubo accidente."),
    ("Accident_Severity", "Después (se confirma en el lugar)", "No", "No", "La severidad final se confirma al llegar; la valoración inicial ya está en Dispatch_Priority. Solo existe si hubo accidente."),
    ("Actual_Response_Time_min", "Después de la llegada", "OBJETIVO", "No", "Variable objetivo de la regresión; sin accidente vale 0."),
    ("Road_Closure_Duration_min", "Después del evento", "No", "No", "Se conoce cuando se reabre la vía."),
    ("rt_atipico_iqr", "Después (derivada del objetivo)", "No", "No", "Se calculó con el tiempo real de respuesta."),
    ("*_imputado (3 columnas)", "Antes del despacho", "Sí", "Sí", "Indican que el dato faltaba en la fuente."),
]


def division_estratificada(df, col, frac=0.8):
    """80/20 manteniendo la proporción de cada clase (sampleBy con seed fija)."""
    clases = [r[0] for r in df.select(col).distinct().collect()]
    train = df.sampleBy(col, {c: frac for c in clases}, seed=SEED)
    test = df.join(train.select("Record_ID"), "Record_ID", "left_anti")
    return train, test


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark(S)
    with medir(S, "calentamiento_jvm", registrar=False):
        for _ in range(2):
            spark.read.parquet(PLATA).write.format("noop").mode("overwrite").save()

    with medir(S, "variables_derivadas") as m:
        plata = spark.read.parquet(PLATA)
        oro = FT.variables_derivadas(plata).cache()
        m["filas"] = oro.count()

    # Evidencia para la tabla de fuga
    num_rev = ["Congestion_Index", "Recorded_Speed_kmh", "Visibility_m", "Driver_Age", "Driver_Experience_yrs",
               "Vehicle_Age_yrs", "Speed_Limit_kmh", FT.EXPECTED]
    evid_clf = oro.groupBy(FT.OBJ_CLF).agg(F.count("*").alias("filas"),
                                           *[F.round(F.avg(c), 3).alias(f"media_{c}") for c in num_rev]).orderBy(FT.OBJ_CLF)
    guardar_csv(evid_clf, "fuga_evidencia_clasificacion.csv")
    acc = oro.filter(F.col(FT.OBJ_CLF) == 1)
    for c in ["Accident_Severity", "Dispatch_Priority", "Collision_Type"]:
        guardar_csv(acc.groupBy(c).agg(F.count("*").alias("filas"),
                                       F.round(F.avg(FT.OBJ_REG), 3).alias("tiempo_medio_min"),
                                       F.round(F.avg(FT.EXPECTED), 3).alias("expected_medio_min"))
                    .orderBy("tiempo_medio_min"), f"fuga_evidencia_regresion_{c}.csv")
    corr = {c: round(acc.stat.corr(c, FT.OBJ_REG), 4) for c in
            [FT.EXPECTED, "Congestion_Index", "Recorded_Speed_kmh", "Visibility_m", "Vehicles_Involved",
             "Road_Closure_Duration_min"]}
    guardar_json({"correlacion_con_tiempo_real_filas_con_accidente": corr}, "fuga_correlaciones.json")
    guardar_csv([{"columna": c, "disponible": d, "regresion": r, "clasificacion": k, "razon": z}
                 for c, d, r, k, z in FUGA], "fuga_datos.csv")

    # Tabla analítica completa (para Spark SQL), particionada por Area_Type
    with medir(S, "escritura_oro_analitica") as m:
        oro.write.mode("overwrite").partitionBy("Area_Type").parquet(f"{ORO}/analitica")
        m["filas"] = oro.count()

    # ---- Regresión: filas con accidente, 80/20 aleatorio
    with medir(S, "division_regresion") as m:
        reg = oro.filter(F.col(FT.OBJ_CLF) == 1).select("Record_ID", FT.OBJ_REG, *FT.CAT_REG, *FT.NUM_REG_CON)
        reg_tr, reg_te = reg.randomSplit([0.8, 0.2], seed=SEED)
        reg_tr.write.mode("overwrite").parquet(f"{ORO}/regresion_train")
        reg_te.write.mode("overwrite").parquet(f"{ORO}/regresion_test")
        reg_tr = spark.read.parquet(f"{ORO}/regresion_train"); reg_te = spark.read.parquet(f"{ORO}/regresion_test")
        n_rtr, n_rte = reg_tr.count(), reg_te.count()
        m["filas"] = n_rtr + n_rte

    # ---- Clasificación: todas las filas, 80/20 estratificado
    with medir(S, "division_clasificacion") as m:
        clf = oro.select("Record_ID", "Area_Type", F.col(FT.OBJ_CLF).cast("double").alias(FT.OBJ_CLF),
                         *[c for c in FT.CAT_CLF if c != "Area_Type"], *FT.NUM_CLF)
        clf_tr, clf_te = division_estratificada(clf, FT.OBJ_CLF)
        clf_tr.write.mode("overwrite").parquet(f"{ORO}/clasificacion_train")
        clf_te.write.mode("overwrite").parquet(f"{ORO}/clasificacion_test")
        clf_tr = spark.read.parquet(f"{ORO}/clasificacion_train"); clf_te = spark.read.parquet(f"{ORO}/clasificacion_test")
        p_tr = clf_tr.agg(F.avg(FT.OBJ_CLF)).first()[0]; p_te = clf_te.agg(F.avg(FT.OBJ_CLF)).first()[0]
        n_ctr, n_cte = clf_tr.count(), clf_te.count()
        m["filas"] = n_ctr + n_cte

    # ---- Pipeline de codificación (ajustado SOLO con entrenamiento) y guardado
    resumen_pipes = {}
    with medir(S, "pipeline_codificacion") as m:
        for nombre, cats, nums, tr in [("regresion_con_expected", FT.CAT_REG, FT.NUM_REG_CON, reg_tr),
                                       ("regresion_sin_expected", FT.CAT_REG, FT.NUM_REG_SIN, reg_tr),
                                       ("clasificacion", FT.CAT_CLF, FT.NUM_CLF, clf_tr)]:
            modelo = Pipeline(stages=FT.etapas_preprocesamiento(cats, nums)).fit(tr)
            modelo.write().overwrite().save(f"{ORO}/preprocesamiento_{nombre}")
            ejemplo = modelo.transform(tr.limit(1)).select("features").first()[0]
            idx_model = modelo.stages[0]
            resumen_pipes[nombre] = {
                "categoricas": len(cats), "numericas": len(nums), "tamano_vector": ejemplo.size,
                "categorias_por_columna": {c: len(l) for c, l in zip(cats, idx_model.labelsArray)},
                "ejemplo_no_ceros": int(ejemplo.numNonzeros())}
    vars_rows = []
    for c in FT.CAT_REG + [x for x in FT.NUM_REG_CON]:
        vars_rows.append({"variable": c, "tipo": "categorica" if c in FT.CAT_REG else "numerica",
                          "regresion_sin_expected": "Sí" if (c in FT.CAT_REG or c in FT.NUM_REG_SIN) else "No",
                          "regresion_con_expected": "Sí",
                          "clasificacion": "Sí" if (c in FT.CAT_CLF or c in FT.NUM_CLF) else "No",
                          "derivada_en_oro": "Sí" if c in ["hora_pico", "fin_de_semana", "clima_adverso", "via_peligrosa",
                                                           "visibilidad_baja", "congestion_alta", "exceso_velocidad",
                                                           "franja_horaria", "hora_sin", "hora_cos"] else "No"})
    guardar_csv(vars_rows, "oro_variables.csv")
    derivadas = oro.select([F.round(F.avg(c) * 100, 2).alias(c) for c in
                            ["hora_pico", "fin_de_semana", "clima_adverso", "via_peligrosa", "visibilidad_baja",
                             "congestion_alta", "exceso_velocidad"]]).first().asDict()
    franjas = {r[0]: r[1] for r in oro.groupBy("franja_horaria").count().collect()}
    tod_vs_hora = [r.asDict() for r in oro.groupBy("Time_of_Day").agg(F.min("Hour").alias("hora_min"),
                                                                     F.max("Hour").alias("hora_max"),
                                                                     F.count("*").alias("filas")).collect()]
    resumen = {"filas_oro_analitica": oro.count(),
               "regresion": {"train": n_rtr, "test": n_rte, "semilla": SEED},
               "clasificacion": {"train": n_ctr, "test": n_cte, "pct_positivos_train": round(100 * p_tr, 3),
                                 "pct_positivos_test": round(100 * p_te, 3), "semilla": SEED, "estratificada": True},
               "pct_filas_con_variable_derivada_en_1": derivadas, "franja_horaria": franjas,
               "time_of_day_vs_hora": tod_vs_hora, "pipelines": resumen_pipes}
    guardar_json(resumen, "oro_resumen.json")
    print("RESUMEN", {k: v for k, v in resumen.items() if k in ("filas_oro_analitica", "regresion", "clasificacion")})
    print("DERIVADAS % en 1:", derivadas)
    print("TIME_OF_DAY vs hora:", tod_vs_hora)
    print("PIPELINES:", {k: (v["tamano_vector"], v["categoricas"], v["numericas"]) for k, v in resumen_pipes.items()})
    print("CORR con tiempo real:", corr)
    print("EVIDENCIA clasificacion:", [r.asDict() for r in evid_clf.collect()])
    oro.unpersist()
    cerrar(spark, S)


if __name__ == "__main__":
    main()
