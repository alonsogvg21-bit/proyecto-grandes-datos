"""Etapa 8. Capa de servicio (arquitectura por lotes inspirada en Lambda, segundo avance).

El modelo final SIN Expected (regresión lineal guardada en HDFS) calcula por lotes la predicción del tiempo
de respuesta para una rejilla de condiciones que el operador puede elegir en el dashboard:
    zona (3) x clima (4) x superficie (5) x hora (24) x congestión (5 niveles) x prioridad (3) = 21,600 casos
Las demás variables toman un valor típico de los accidentes de ENTRENAMIENTO de esa zona y clima
(mediana para numéricas, moda para categóricas). El resultado (CSV pequeño) lo lee Streamlit, que así
no necesita Spark: es la "vista de servicio" que la capa por lotes deja precalculada.

Ejecutar:  bash scripts/ejecutar.sh src/08_servicio.py
"""
from pyspark.ml import PipelineModel
from pyspark.sql import Window
from pyspark.sql import functions as F

import features as FT
from utils_tiempo import LAGO, ORO, cerrar, crear_spark, guardar_csv, guardar_json, medir

S = "08_servicio"
MODELO = f"{LAGO}/modelos/regresion_LR_sin_expected"
CONGESTION = [10.0, 30.0, 50.0, 70.0, 90.0]


def moda(df, col, por):
    w = Window.partitionBy(*por).orderBy(F.desc("n"), F.asc(col))
    return (df.groupBy(*por, col).agg(F.count("*").alias("n"))
            .withColumn("r", F.row_number().over(w)).filter("r = 1").select(*por, col))


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark(S)
    with medir(S, "rejilla_y_prediccion") as m:
        tr = spark.read.parquet(f"{ORO}/regresion_train")
        por = ["Area_Type", "Weather"]
        tipicos = tr.groupBy(*por).agg(
            *[F.expr(f"percentile_approx({c}, 0.5)").alias(c) for c in
              ["Speed_Limit_kmh", "Visibility_m", "Driver_Age", "Driver_Experience_yrs", "Vehicle_Age_yrs",
               "Recorded_Speed_kmh", "Vehicles_Involved", "Month"]])
        for c in ["Road_Type", "Intersection_Type", "Vehicle_Type", "Collision_Type"]:
            tipicos = tipicos.join(moda(tr, c, por), por)
        ejes = (spark.createDataFrame([(r,) for r in ["Clear", "Rain", "Fog", "Snow"]], ["Weather"])
                .crossJoin(spark.createDataFrame([(r,) for r in ["Dry", "Wet", "Snowy", "Icy", "Standing Water"]], ["Road_Condition"]))
                .crossJoin(spark.range(24).select(F.col("id").cast("int").alias("Hour")))
                .crossJoin(spark.createDataFrame([(c,) for c in CONGESTION], ["Congestion_Index"]))
                .crossJoin(spark.createDataFrame([(p,) for p in ["High", "Medium", "Standard"]], ["Dispatch_Priority"])))
        rejilla = (ejes.join(tipicos, "Weather")
                   .withColumn("Is_Holiday", F.lit(0)).withColumn("Day_of_Week", F.lit("Wednesday"))
                   .withColumn("Time_of_Day",
                               F.when(F.col("Hour").between(6, 9), "Morning Peak")
                                .when(F.col("Hour").between(10, 15), "Midday")
                                .when(F.col("Hour").between(16, 19), "Evening Peak").otherwise("Night"))
                   .withColumn("Visibility_m_imputado", F.lit(0))
                   .withColumn("Driver_Experience_yrs_imputado", F.lit(0))
                   .withColumn("Recorded_Speed_kmh_imputado", F.lit(0)))
        rejilla = FT.variables_derivadas(rejilla)
        pred = PipelineModel.load(MODELO).transform(rejilla)
        salida = pred.select(F.col("Area_Type").alias("zona"), F.col("Weather").alias("clima"),
                             F.col("Road_Condition").alias("superficie"), F.col("Hour").alias("hora"),
                             F.col("Congestion_Index").alias("congestion"), F.col("Dispatch_Priority").alias("prioridad"),
                             F.round("prediction", 2).alias("tiempo_estimado_min")).orderBy(
            "zona", "clima", "superficie", "hora", "congestion", "prioridad")
        filas = guardar_csv(salida, "servicio/predicciones_rejilla.csv")
        m["filas"] = len(filas)
    guardar_json({"modelo": MODELO, "casos": len(filas),
                  "ejes": {"zona": 3, "clima": 4, "superficie": 5, "hora": 24, "congestion": CONGESTION, "prioridad": 3},
                  "valores_fijos": "Día miércoles, no festivo; numéricas = mediana y categóricas = moda de los "
                                   "accidentes de entrenamiento de la misma zona y clima.",
                  "nota": "Capa de servicio de la arquitectura por lotes: predicciones precalculadas por Spark "
                          "que el dashboard consulta sin ejecutar Spark."}, "servicio/resumen.json")
    cerrar(spark, S)


if __name__ == "__main__":
    main()
