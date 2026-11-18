"""Etapa 7. Prueba de escalabilidad (núcleos/workers y volumen).

Modo "preparar": genera en HDFS las entradas de cada volumen a partir de Bronce (no se mide):
    v025, v050 (muestras con seed=42), v100 (Bronce completo), v2x y v5x (PRUEBA DE CARGA: Bronce
    replicado 2 y 5 veces con Record_ID distinto en cada copia).
Modo "correr": una corrida de la carga de trabajo, con tiempos por paso:
    1) limpieza   (mismas reglas que Plata + variables derivadas, escritura particionada en HDFS)
    2) consulta   (consulta pesada: ranking con funciones de ventana + agregación por 6 columnas)
    3) entrenamiento (GBTClassifier de Accident_Occurred con parámetros fijos, sin validación cruzada)
    y opcionalmente --poda: consulta filtrada por Area_Type sobre tabla particionada vs. sin particionar.
Cada corrida agrega una fila a resultados/escalabilidad/corridas.csv.

Uso: lo lanza scripts/escalabilidad.sh, por ejemplo
    bash scripts/ejecutar.sh src/07_escalabilidad.py correr --config D --volumen v100 --rep 1
"""
import argparse
import csv
import statistics
import time
from datetime import datetime

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import Imputer
from pyspark.sql import functions as F

import features as FT
from utils_tiempo import BRONCE, LAGO, RESULTADOS, SEED, cerrar, crear_spark, guardar_json

S = "07_escalabilidad"
BASE = f"{LAGO}/escalabilidad"
VOLUMENES = {"v025": 0.25, "v050": 0.50, "v100": 1.0, "v2x": 2, "v5x": 5}
CSV = RESULTADOS / "escalabilidad" / "corridas.csv"
CONSULTA = """
    WITH c AS (
        SELECT Area_Type AS zona, Weather, Road_Condition, franja_horaria,
               COUNT(*) AS n, AVG(Actual_Response_Time_min) AS t
        FROM esc WHERE Accident_Occurred = 1
        GROUP BY Area_Type, Weather, Road_Condition, franja_horaria)
    SELECT *, RANK() OVER (PARTITION BY zona ORDER BY t DESC) AS lugar FROM c"""
CONSULTA2 = """
    SELECT Area_Type, Weather, Road_Condition, franja_horaria, Road_Type, Vehicle_Type,
           COUNT(*) n, AVG(Congestion_Index) c, AVG(Recorded_Speed_kmh) v, SUM(Accident_Occurred) a
    FROM esc GROUP BY Area_Type, Weather, Road_Condition, franja_horaria, Road_Type, Vehicle_Type"""


def preparar(spark):
    b = spark.read.parquet(BRONCE)
    filas = {}
    for nombre, f in VOLUMENES.items():
        if f < 1:
            df = b.sample(fraction=f, seed=SEED)
        elif f == 1:
            df = b
        else:
            df = None
            for k in range(f):
                copia = b.withColumn("Record_ID", F.concat("Record_ID", F.lit(f"_r{k}")))
                df = copia if df is None else df.unionByName(copia)
        df.write.mode("overwrite").parquet(f"{BASE}/{nombre}")
        filas[nombre] = spark.read.parquet(f"{BASE}/{nombre}").count()
        print(f"[preparar] {nombre}: {filas[nombre]} filas", flush=True)
    guardar_json({"filas_por_volumen": filas, "nota": "v2x y v5x son una PRUEBA DE CARGA: Bronce replicado "
                  "2 y 5 veces con Record_ID distinto en cada copia."}, "escalabilidad/volumenes.json")


def limpiar(df):
    df = df.drop("fecha_ingesta", "archivo_origen").dropDuplicates()
    df = df.withColumn("Weather", F.initcap(F.lower(F.trim("Weather"))))
    df = df.withColumn("Recorded_Speed_kmh", F.when(F.col("Recorded_Speed_kmh") > 250, F.lit(None))
                       .otherwise(F.col("Recorded_Speed_kmh")))
    nums = ["Visibility_m", "Driver_Experience_yrs", "Recorded_Speed_kmh"]
    for c in nums:
        df = df.withColumn(f"{c}_imputado", F.col(c).isNull().cast("int"))
    df = Imputer(strategy="median", inputCols=nums, outputCols=nums).fit(df).transform(df)
    return FT.variables_derivadas(df)


def correr(spark, a):
    sc = spark.sparkContext
    entrada = f"{BASE}/{a.volumen}"
    salida = f"{BASE}/_trabajo_{a.config}"
    # calentamiento (arranque de ejecutores y JIT; no se mide, ver bitácora R9)
    spark.read.parquet(entrada).write.format("noop").mode("overwrite").save()
    t = {}
    t0 = time.perf_counter()
    df = spark.read.parquet(entrada)
    n_entrada = df.count()
    limpiar(df).write.mode("overwrite").partitionBy("Area_Type").parquet(salida)
    t["limpieza_s"] = time.perf_counter() - t0

    esc = spark.read.parquet(salida)
    esc.createOrReplaceTempView("esc")
    t0 = time.perf_counter()
    spark.sql(CONSULTA).collect()
    spark.sql(CONSULTA2).collect()
    t["consulta_s"] = time.perf_counter() - t0

    t0 = time.perf_counter()
    lab = FT.OBJ_CLF
    datos = esc.select(F.col(lab).cast("double").alias(lab), *FT.CAT_CLF, *FT.NUM_CLF)
    n, n1 = datos.count(), datos.filter(F.col(lab) == 1).count()
    datos = datos.withColumn("peso", F.when(F.col(lab) == 1, n / (2.0 * n1)).otherwise(n / (2.0 * (n - n1))))
    gbt = GBTClassifier(featuresCol="features_arbol", labelCol=lab, weightCol="peso", seed=SEED, maxBins=64,
                        maxIter=20, maxDepth=5, stepSize=0.1)
    modelo = Pipeline(stages=FT.etapas_arboles(FT.CAT_CLF, FT.NUM_CLF) + [gbt]).fit(datos)
    t["entrenamiento_s"] = time.perf_counter() - t0
    t["total_s"] = t["limpieza_s"] + t["consulta_s"] + t["entrenamiento_s"]

    poda = {}
    if a.poda:  # O1 con más volumen (bitácora R11)
        plana = f"{BASE}/_plana_{a.config}"
        esc.write.mode("overwrite").parquet(plana)
        spark.read.parquet(plana).createOrReplaceTempView("esc_plana")
        q = ("SELECT Weather, COUNT(*) n, AVG(Actual_Response_Time_min) t FROM {} "
             "WHERE Area_Type = 'Rural' AND Accident_Occurred = 1 GROUP BY Weather")
        for et, tabla in [("sin_particion", "esc_plana"), ("particionada", "esc")]:
            spark.sql(q.format(tabla)).collect()
            ts = []
            for _ in range(5):
                t0 = time.perf_counter(); spark.sql(q.format(tabla)).collect(); ts.append(time.perf_counter() - t0)
            poda[f"poda_{et}_s"] = round(statistics.median(ts), 3)

    import json, urllib.request
    ejec = json.loads(urllib.request.urlopen(
        f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/executors", timeout=30).read())
    n_ejec = len([e for e in ejec if e["id"] != "driver"])
    hosts_ejec = sorted({e["hostPort"].split(":")[0] for e in ejec if e["id"] != "driver"})
    fila = {"fecha": datetime.now().isoformat(timespec="seconds"), "config": a.config, "workers": a.workers,
            "cores_max": sc.getConf().get("spark.cores.max"), "ejecutores": n_ejec,
            "hosts_ejecutores": "|".join(hosts_ejec),
            "executor_memory": sc.getConf().get("spark.executor.memory"), "volumen": a.volumen,
            "filas_entrada": n_entrada, "filas_entrenamiento": n, "rep": a.rep,
            **{k: round(v, 3) for k, v in t.items()},
            "poda_sin_particion_s": poda.get("poda_sin_particion_s", ""),
            "poda_particionada_s": poda.get("poda_particionada_s", "")}
    CSV.parent.mkdir(parents=True, exist_ok=True)
    nuevo = not CSV.exists()
    with open(CSV, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(fila.keys()))
        if nuevo:
            w.writeheader()
        w.writerow(fila)
    print("CORRIDA", fila, flush=True)
    del modelo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("modo", choices=["preparar", "correr"])
    ap.add_argument("--config", default="X"); ap.add_argument("--workers", type=int, default=1)
    ap.add_argument("--volumen", default="v100"); ap.add_argument("--rep", type=int, default=1)
    ap.add_argument("--poda", action="store_true")
    a = ap.parse_args()
    spark = crear_spark(f"{S}_{a.modo}_{a.config}_{a.volumen}_{a.rep}")
    # particiones de shuffle = núcleos de la configuración (sección 2.1 y O4)
    spark.conf.set("spark.sql.shuffle.partitions", spark.sparkContext.getConf().get("spark.cores.max", "2"))
    if a.modo == "preparar":
        preparar(spark)
        cerrar(spark)
    else:
        correr(spark, a)
        # métricas por etapa (incluye tiempo de GC) para explicar corridas lentas; se toman DESPUÉS de medir
        cerrar(spark, f"esc_{a.config}_{a.volumen}_r{a.rep}")


if __name__ == "__main__":
    main()
