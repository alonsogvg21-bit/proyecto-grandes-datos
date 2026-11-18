"""Utilidades comunes del pipeline (se ejecutan dentro del clúster Docker).

- medir(): mide el tiempo de cada etapa y lo agrega a resultados/tiempos_etapas.csv
- crear_spark(): SparkSession con la configuración documentada en el reporte (sección 2.1)
- guardar_csv()/guardar_json(): el driver escribe resultados PEQUEÑOS en /opt/proyecto/resultados
  (carpeta montada desde Windows); los datos grandes (Parquet) van a HDFS.
"""
import csv
import json
import os
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

# Raíz fija: spark-submit --py-files copia este archivo a /tmp, así que no se usa __file__
RAIZ = Path(os.environ.get("PROYECTO_RAIZ", "/opt/proyecto"))
RESULTADOS = RAIZ / "resultados"
MODELOS_LOCAL = RAIZ / "modelos"
CSV_TIEMPOS = RESULTADOS / "tiempos_etapas.csv"
SEED = 42

# Spark también está en la red de HDFS (docker-compose.proyecto.yml), así que se llega al NameNode
# por su nombre interno, sin pasar por la redirección de puertos de Windows (bitácora R10).
# Las prácticas usaban hdfs://host.docker.internal:8020 (se puede volver con HDFS_URL).
HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:8020")
LAGO = f"{HDFS}/bigdata/proyecto"
RAW_CSV = f"{LAGO}/raw/synthetic_traffic_benchmark_200k.csv"
BRONCE = f"{LAGO}/bronce/trafico"
PLATA = f"{LAGO}/plata/trafico"
ORO = f"{LAGO}/oro"
MASTER = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")


def registrar_tiempo(script, etapa, segundos, filas=None, nota=""):
    RESULTADOS.mkdir(exist_ok=True)
    nuevo = not CSV_TIEMPOS.exists()
    with open(CSV_TIEMPOS, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nuevo:
            w.writerow(["fecha", "script", "etapa", "segundos", "filas", "nota"])
        w.writerow([datetime.now().isoformat(timespec="seconds"), script, etapa,
                    round(segundos, 3), "" if filas is None else filas, nota])


@contextmanager
def medir(script, etapa, nota="", registrar=True):
    """with medir("01_ingesta", "lectura_csv") as m: ...; m["filas"] = n"""
    info = {"filas": None}
    t0 = time.perf_counter()
    yield info
    info["segundos"] = time.perf_counter() - t0
    if registrar:
        registrar_tiempo(script, etapa, info["segundos"], info.get("filas"), nota)
    print(f"[tiempo] {script} | {etapa}: {info['segundos']:.2f} s", flush=True)


def crear_spark(app, shuffle_particiones=4, extra=None):
    """La memoria del driver y del ejecutor se pasan en spark-submit (scripts/ejecutar.sh),
    porque en modo cliente la JVM del driver ya está creada cuando corre este código."""
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.appName(app).master(MASTER)
         .config("spark.sql.shuffle.partitions", str(shuffle_particiones))
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("LOG_NIVEL", "ERROR"))
    return spark


def guardar_csv(df_o_filas, nombre, columnas=None):
    """Guarda un resultado pequeño (DataFrame de Spark ya agregado o lista de dicts)."""
    ruta = RESULTADOS / nombre
    ruta.parent.mkdir(parents=True, exist_ok=True)
    if hasattr(df_o_filas, "collect"):
        columnas = df_o_filas.columns
        filas = [r.asDict() for r in df_o_filas.collect()]
    else:
        filas = list(df_o_filas)
        columnas = columnas or (list(filas[0].keys()) if filas else [])
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columnas)
        w.writeheader()
        for fila in filas:
            w.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in fila.items()})
    print(f"[resultado] {ruta.relative_to(RAIZ)} ({len(filas)} filas)", flush=True)
    return filas


def metricas_etapas(spark, nombre):
    """Guarda las métricas de cada etapa (stage) de la aplicación desde la API REST del driver:
    duración, tiempo de ejecución en ejecutores, tiempo de GC y bytes de shuffle."""
    import urllib.request
    sc = spark.sparkContext
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    try:
        stages = json.loads(urllib.request.urlopen(f"{base}/stages?status=complete", timeout=30).read())
    except Exception as e:  # noqa: BLE001
        print("[aviso] no se pudieron leer las métricas de etapas:", e)
        return []
    filas = []
    for s in sorted(stages, key=lambda s: s["stageId"]):
        ini, fin = s.get("submissionTime"), s.get("completionTime")
        dur = None
        if ini and fin:
            fmt = "%Y-%m-%dT%H:%M:%S.%f%Z"
            dur = (datetime.strptime(fin.replace("GMT", "UTC"), fmt)
                   - datetime.strptime(ini.replace("GMT", "UTC"), fmt)).total_seconds()
        filas.append({"stage_id": s["stageId"], "nombre": s["name"][:80], "tareas": s["numTasks"],
                      "duracion_s": dur, "ejecucion_ejecutor_s": s["executorRunTime"] / 1000,
                      "gc_s": s.get("jvmGcTime", 0) / 1000,
                      "shuffle_lectura_mb": round(s.get("shuffleReadBytes", 0) / 2**20, 3),
                      "shuffle_escritura_mb": round(s.get("shuffleWriteBytes", 0) / 2**20, 3),
                      "entrada_mb": round(s.get("inputBytes", 0) / 2**20, 3)})
    guardar_csv(filas, f"metricas_spark/{nombre}.csv")
    return filas


def cerrar(spark, nombre_metricas=None):
    """Guarda las métricas de etapas, deja la UI abierta PAUSA_UI segundos (capturas) y cierra."""
    if nombre_metricas:
        metricas_etapas(spark, nombre_metricas)
    pausa = int(os.environ.get("PAUSA_UI", "0") or 0)
    if pausa > 0:
        print(f"[ui] aplicación abierta {pausa} s en http://localhost:4041", flush=True)
        time.sleep(pausa)
    spark.stop()
    print("[fin] ok", flush=True)  # scripts/ejecutar.sh revisa esta marca (bitácora R12)


def guardar_json(obj, nombre):
    ruta = RESULTADOS / nombre
    ruta.parent.mkdir(parents=True, exist_ok=True)
    ruta.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(f"[resultado] {ruta.relative_to(RAIZ)}", flush=True)
