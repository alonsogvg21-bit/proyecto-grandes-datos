"""Definición compartida de variables (etapas 3 y 5).

Las decisiones de qué columna entra en cada modelo salen de la revisión de fuga de datos
(resultados/fuga_datos.csv, generada por 03_oro.py).
"""
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

OBJ_REG = "Actual_Response_Time_min"
OBJ_CLF = "Accident_Occurred"
EXPECTED = "Baseline_Expected_Response_Time_min"

# Variables conocidas ANTES del evento (sirven para los dos modelos)
CAT_BASE = ["Day_of_Week", "Time_of_Day", "franja_horaria", "Area_Type", "Road_Type", "Intersection_Type",
            "Weather", "Road_Condition", "Vehicle_Type"]
NUM_BASE = ["Hour", "Month", "Is_Holiday", "Speed_Limit_kmh", "Visibility_m", "Congestion_Index", "Driver_Age",
            "Driver_Experience_yrs", "Vehicle_Age_yrs", "Recorded_Speed_kmh",
            "hora_pico", "fin_de_semana", "clima_adverso", "via_peligrosa", "visibilidad_baja", "congestion_alta",
            "exceso_velocidad", "hora_sin", "hora_cos",
            "Visibility_m_imputado", "Driver_Experience_yrs_imputado", "Recorded_Speed_kmh_imputado"]

# Regresión (solo filas con accidente): además, lo que se sabe AL DESPACHAR (lo reporta la llamada al 911
# o lo asigna el operador)
CAT_REG = CAT_BASE + ["Collision_Type", "Dispatch_Priority"]
NUM_REG_SIN = NUM_BASE + ["Vehicles_Involved"]
NUM_REG_CON = NUM_REG_SIN + [EXPECTED]

# Clasificación (todas las filas): solo lo que existe antes de saber si hubo accidente
CAT_CLF = CAT_BASE
NUM_CLF = NUM_BASE


def variables_derivadas(df):
    """Variables nuevas de la capa Oro (todas con transformaciones distribuidas de Spark)."""
    return (df
            .withColumn("hora_pico", F.col("Time_of_Day").isin("Morning Peak", "Evening Peak").cast("int"))
            .withColumn("fin_de_semana", F.col("Day_of_Week").isin("Saturday", "Sunday").cast("int"))
            .withColumn("clima_adverso", F.col("Weather").isin("Rain", "Snow", "Fog").cast("int"))
            .withColumn("via_peligrosa", (F.col("Road_Condition") != "Dry").cast("int"))
            .withColumn("visibilidad_baja", (F.col("Visibility_m") < 1000).cast("int"))
            .withColumn("congestion_alta", (F.col("Congestion_Index") >= 75).cast("int"))
            .withColumn("exceso_velocidad", (F.col("Recorded_Speed_kmh") > F.col("Speed_Limit_kmh")).cast("int"))
            .withColumn("franja_horaria",
                        F.when(F.col("Hour") < 6, "Madrugada (0-5)")
                         .when(F.col("Hour") < 12, "Mañana (6-11)")
                         .when(F.col("Hour") < 18, "Tarde (12-17)")
                         .otherwise("Noche (18-23)"))
            # hora como círculo: las 23 h quedan cerca de las 0 h
            .withColumn("hora_sin", F.sin(2 * 3.141592653589793 * F.col("Hour") / 24))
            .withColumn("hora_cos", F.cos(2 * 3.141592653589793 * F.col("Hour") / 24)))


def etapas_preprocesamiento(categoricas, numericas, salida="features"):
    """StringIndexer + OneHotEncoder para categóricas y VectorAssembler para todo.
    handleInvalid='keep' reserva un índice para categorías que no aparezcan en entrenamiento."""
    idx = [f"{c}_idx" for c in categoricas]
    ohe = [f"{c}_ohe" for c in categoricas]
    return [
        StringIndexer(inputCols=categoricas, outputCols=idx, handleInvalid="keep", stringOrderType="frequencyDesc"),
        OneHotEncoder(inputCols=idx, outputCols=ohe, handleInvalid="keep", dropLast=True),
        VectorAssembler(inputCols=ohe + numericas, outputCol=salida, handleInvalid="error"),
    ]


def etapas_arboles(categoricas, numericas, salida="features_arbol"):
    """Para RF/GBT: StringIndexer sin one-hot (los árboles separan por índice de categoría)."""
    idx = [f"{c}_idx" for c in categoricas]
    return [
        StringIndexer(inputCols=categoricas, outputCols=idx, handleInvalid="keep", stringOrderType="frequencyDesc"),
        VectorAssembler(inputCols=idx + numericas, outputCol=salida, handleInvalid="error"),
    ]
