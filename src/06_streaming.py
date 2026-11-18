"""Etapa 6. SIMULACIÓN de streaming con Spark Structured Streaming.

Un hilo "productor" toma los accidentes del conjunto de prueba (oro/regresion_test), los divide en lotes
pequeños y cada pocos segundos deja un archivo JSON en una carpeta de HDFS, como si fueran llamadas al 911
que van llegando. La consulta de streaming lee esa carpeta con readStream, aplica el modelo final (regresión
guardada en HDFS) y escribe las predicciones. Se mide la latencia de cada micro-lote.

IMPORTANTE: es una simulación con archivos. En producción la fuente sería Apache Kafka
(spark.readStream.format("kafka")), como propone la capa de velocidad del segundo avance.

Ejecutar:  bash scripts/ejecutar.sh src/06_streaming.py
"""
import json
import statistics
import threading
import time

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

import features as FT
from utils_tiempo import LAGO, ORO, cerrar, crear_spark, guardar_csv, guardar_json, medir

S = "06_streaming"
BASE = f"{LAGO}/streaming"
STAGING, ENTRADA = f"{BASE}/_staging", f"{BASE}/entrada"
SALIDA, CHECKPOINT = f"{BASE}/predicciones", f"{BASE}/checkpoint"
MODELO = f"{LAGO}/modelos/regresion_LR_con_expected"
N_LOTES, PAUSA_S, TRIGGER = 8, 5, "2 seconds"


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark(S)
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(LAGO), spark._jsc.hadoopConfiguration())
    P = jvm.org.apache.hadoop.fs.Path
    for d in (STAGING, ENTRADA, SALIDA, CHECKPOINT):          # empezar limpio
        fs.delete(P(d), True)
    fs.mkdirs(P(ENTRADA))

    with medir(S, "carga_modelo_y_datos"):
        modelo = PipelineModel.load(MODELO)
        prueba = spark.read.parquet(f"{ORO}/regresion_test")
        esquema = prueba.schema.add("lote", "integer").add("llegada_epoch", "double")
        filas = prueba.withColumn("lote", (F.rand(42) * N_LOTES).cast("int")).cache()
        n_total = filas.count()
        modelo.transform(prueba.limit(10)).count()  # calentar el modelo

    # ---------------- Consulta de streaming
    metricas = []

    def procesar_lote(df, batch_id):
        t_ini = time.time()
        df = df.persist()  # sin esto, cada acción vuelve a leer el archivo (bitácora R14)
        n = df.count()
        if n == 0:
            df.unpersist()
            return
        pred = modelo.transform(df).select("Record_ID", "lote", "llegada_epoch", "Area_Type", FT.OBJ_REG, FT.EXPECTED,
                                           F.col("prediction").alias("prediccion"))
        pred.write.mode("append").parquet(SALIDA)
        t_fin = time.time()
        llegada = df.agg(F.min("llegada_epoch")).first()[0]
        metricas.append({"micro_lote": batch_id, "filas": n, "lotes_productor": df.select("lote").distinct().count(),
                         "segundos_procesamiento": round(t_fin - t_ini, 3),
                         "latencia_llegada_a_prediccion_s": round(t_fin - llegada, 3)})
        df.unpersist()
        print(f"[micro-lote {batch_id}] filas={n} procesamiento={t_fin - t_ini:.2f} s "
              f"latencia={t_fin - llegada:.2f} s", flush=True)

    flujo = (spark.readStream.schema(esquema).option("maxFilesPerTrigger", 1).json(ENTRADA))
    consulta = (flujo.writeStream.foreachBatch(procesar_lote).option("checkpointLocation", CHECKPOINT)
                .trigger(processingTime=TRIGGER).queryName("prediccion_tiempo_respuesta").start())

    # ---------------- Productor (simula llamadas que llegan)
    envios = []

    def productor():
        for lote in range(N_LOTES):
            t = time.time()
            datos = filas.filter(F.col("lote") == lote).withColumn("llegada_epoch", F.lit(t))
            destino_tmp = f"{STAGING}/lote_{lote:02d}"
            datos.coalesce(1).write.mode("overwrite").json(destino_tmp)
            parte = [s.getPath() for s in fs.listStatus(P(destino_tmp)) if s.getPath().getName().startswith("part-")][0]
            llegada = time.time()
            fs.rename(parte, P(f"{ENTRADA}/llamadas_lote_{lote:02d}.json"))   # aparece completo (atómico)
            envios.append({"lote": lote, "filas": datos.count(), "llegada_epoch": llegada})
            print(f"[productor] lote {lote} enviado", flush=True)
            time.sleep(PAUSA_S)

    with medir(S, "streaming_total", nota=f"{N_LOTES} lotes cada {PAUSA_S} s, trigger {TRIGGER}") as m:
        hilo = threading.Thread(target=productor)
        hilo.start(); hilo.join()
        limite = time.time() + 60
        while sum(x["filas"] for x in metricas) < n_total and time.time() < limite:
            time.sleep(1)
        consulta.processAllAvailable()
        progreso = [p if isinstance(p, dict) else json.loads(p.json) for p in consulta.recentProgress]
        consulta.stop()
        m["filas"] = sum(x["filas"] for x in metricas)

    # ---------------- Resultados y verificación
    pred = spark.read.parquet(SALIDA)
    n_pred = pred.count()
    mae_stream = pred.agg(F.avg(F.abs(F.col("prediccion") - F.col(FT.OBJ_REG)))).first()[0]
    lat = [x["latencia_llegada_a_prediccion_s"] for x in metricas]
    proc = [x["segundos_procesamiento"] for x in metricas]
    guardar_csv(metricas, "streaming/latencias_microlotes.csv")
    guardar_csv([{"batchId": p["batchId"], "numInputRows": p["numInputRows"],
                  "processedRowsPerSecond": round(p.get("processedRowsPerSecond", 0), 2),
                  "triggerExecution_ms": p["durationMs"].get("triggerExecution"),
                  "addBatch_ms": p["durationMs"].get("addBatch"),
                  "getBatch_ms": p["durationMs"].get("getBatch"),
                  "latestOffset_ms": p["durationMs"].get("latestOffset")} for p in progreso if p["numInputRows"] > 0],
                "streaming/progreso_spark.csv")
    resumen = {"es_simulacion": True,
               "descripcion": "Archivos JSON en una carpeta de HDFS simulan llamadas que llegan; en producción la "
                              "fuente sería Apache Kafka.",
               "modelo": MODELO, "lotes_enviados": N_LOTES, "segundos_entre_lotes": PAUSA_S, "trigger": TRIGGER,
               "filas_enviadas": n_total, "filas_con_prediccion": n_pred, "micro_lotes_con_datos": len(metricas),
               "latencia_mediana_s": round(statistics.median(lat), 3), "latencia_max_s": round(max(lat), 3),
               "latencia_min_s": round(min(lat), 3),
               "procesamiento_mediana_s": round(statistics.median(proc), 3),
               "mae_predicciones_streaming": round(mae_stream, 4),
               "nota_mae": "Debe coincidir con el MAE del mismo modelo en lote (resultados/modelos/metricas_regresion.csv)."}
    guardar_json(resumen, "streaming/resumen.json")
    print("RESUMEN", resumen, flush=True)
    filas.unpersist()
    cerrar(spark, S)


if __name__ == "__main__":
    main()
