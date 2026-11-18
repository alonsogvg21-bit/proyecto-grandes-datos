"""Etapa 4. Consultas con Spark SQL y evidencia de optimización.

Consultas (resultados/consultas_sql/q*.csv):
  Q1 tiempo de respuesta por clima y tipo de zona
  Q2 tiempo de respuesta por franja horaria (y hora pico)
  Q3 tiempo de respuesta por superficie de la vía
  Q4 efecto de la congestión (rangos del índice) en el tiempo y en la tasa de accidentes
  Q5 ranking con funciones de ventana: peores combinaciones de condiciones por zona
  Q6 tasa de accidentes por clima y zona (todas las filas)
  Q7 broadcast join con una tabla pequeña (catálogo de clima en español)
Optimizaciones (resultados/consultas_sql/optimizaciones.csv), mediana de 5 repeticiones tras calentar:
  O1 poda de particiones por Area_Type (tabla particionada vs. sin particionar) + explain (PartitionFilters)
  O2 cache() de la vista de accidentes reutilizada por Q1, Q2, Q3 y Q5
  O3 broadcast join vs. sort-merge join
  O4 spark.sql.shuffle.partitions (200 por defecto vs. 16 vs. 4, con y sin AQE)

Ejecutar:  bash scripts/ejecutar.sh src/04_sql.py
"""
import json
import statistics
import time
import urllib.request

from pyspark.sql import functions as F

from utils_tiempo import ORO, RESULTADOS, cerrar, crear_spark, guardar_csv, guardar_json, medir

S = "04_sql"
REP = 5
ANALITICA = f"{ORO}/analitica"
PLANA = f"{ORO}/_analitica_sin_particion"
DIR = "consultas_sql"

CONSULTAS = {
    "q1_clima_zona": """
        SELECT Area_Type AS zona, Weather AS clima,
               COUNT(*) AS accidentes,
               ROUND(AVG(Actual_Response_Time_min), 2) AS tiempo_medio_min,
               ROUND(PERCENTILE_APPROX(Actual_Response_Time_min, 0.9), 2) AS tiempo_p90_min,
               ROUND(AVG(Baseline_Expected_Response_Time_min), 2) AS expected_medio_min
        FROM accidentes
        GROUP BY Area_Type, Weather
        ORDER BY tiempo_medio_min DESC""",
    "q2_franja_horaria": """
        SELECT franja_horaria, hora_pico,
               COUNT(*) AS accidentes,
               ROUND(AVG(Actual_Response_Time_min), 2) AS tiempo_medio_min,
               ROUND(STDDEV(Actual_Response_Time_min), 2) AS desviacion_min
        FROM accidentes
        GROUP BY franja_horaria, hora_pico
        ORDER BY tiempo_medio_min DESC""",
    "q3_superficie_via": """
        SELECT Road_Condition AS superficie,
               COUNT(*) AS accidentes,
               ROUND(AVG(Actual_Response_Time_min), 2) AS tiempo_medio_min,
               ROUND(AVG(Actual_Response_Time_min) - (SELECT AVG(Actual_Response_Time_min) FROM accidentes), 2)
                   AS diferencia_vs_promedio_min
        FROM accidentes
        GROUP BY Road_Condition
        ORDER BY tiempo_medio_min DESC""",
    "q4_congestion": """
        SELECT CASE WHEN Congestion_Index < 25 THEN '1) 0-25'
                    WHEN Congestion_Index < 50 THEN '2) 25-50'
                    WHEN Congestion_Index < 75 THEN '3) 50-75'
                    ELSE '4) 75-100' END AS rango_congestion,
               COUNT(*) AS registros,
               SUM(Accident_Occurred) AS accidentes,
               ROUND(100 * AVG(Accident_Occurred), 2) AS tasa_accidentes_pct,
               ROUND(AVG(CASE WHEN Accident_Occurred = 1 THEN Actual_Response_Time_min END), 2) AS tiempo_medio_min,
               ROUND(AVG(Recorded_Speed_kmh), 2) AS velocidad_media_kmh
        FROM trafico
        GROUP BY 1
        ORDER BY 1""",
    "q5_ranking_peores_condiciones": """
        WITH combinaciones AS (
            SELECT Area_Type AS zona, Weather AS clima, Road_Condition AS superficie, franja_horaria,
                   COUNT(*) AS accidentes,
                   AVG(Actual_Response_Time_min) AS tiempo_medio_min
            FROM accidentes
            GROUP BY Area_Type, Weather, Road_Condition, franja_horaria
            HAVING COUNT(*) >= 30
        ), ranking AS (
            SELECT *,
                   RANK() OVER (PARTITION BY zona ORDER BY tiempo_medio_min DESC) AS lugar,
                   ROUND(tiempo_medio_min - AVG(tiempo_medio_min) OVER (PARTITION BY zona), 2) AS sobre_promedio_zona_min
            FROM combinaciones
        )
        SELECT zona, lugar, clima, superficie, franja_horaria, accidentes,
               ROUND(tiempo_medio_min, 2) AS tiempo_medio_min, sobre_promedio_zona_min
        FROM ranking
        WHERE lugar <= 5
        ORDER BY zona, lugar""",
    "q6_tasa_accidentes_clima_zona": """
        SELECT Area_Type AS zona, Weather AS clima,
               COUNT(*) AS registros, SUM(Accident_Occurred) AS accidentes,
               ROUND(100 * AVG(Accident_Occurred), 2) AS tasa_accidentes_pct
        FROM trafico
        GROUP BY Area_Type, Weather
        ORDER BY tasa_accidentes_pct DESC""",
    "q7_broadcast_catalogo_clima": """
        SELECT /*+ BROADCAST(c) */ c.clima_es, c.riesgo,
               COUNT(*) AS accidentes,
               ROUND(AVG(a.Actual_Response_Time_min), 2) AS tiempo_medio_min
        FROM accidentes a
        JOIN catalogo_clima c ON a.Weather = c.Weather
        GROUP BY c.clima_es, c.riesgo
        ORDER BY tiempo_medio_min DESC""",
}
# Tabla pequeña (dimensión): traducción del clima y nivel de riesgo para el reporte
CATALOGO_CLIMA = [("Clear", "Despejado", "Bajo"), ("Rain", "Lluvia", "Medio"),
                  ("Fog", "Niebla", "Alto"), ("Snow", "Nieve", "Alto")]


def explain(df, modo="formatted"):
    return df.sparkSession._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), modo)


def ultima_sql(spark):
    """Métricas de la última consulta SQL ejecutada (API REST del driver)."""
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?details=true&planDescription=false&length=1000"
    datos = json.loads(urllib.request.urlopen(url, timeout=30).read())
    q = max(datos, key=lambda x: x["id"])
    met = {"archivos_leidos": 0, "bytes_leidos_mb": 0.0, "particiones_leidas": 0, "joins": set()}
    for n in q.get("nodes", []):
        nombre = n["nodeName"]
        if "Join" in nombre:
            met["joins"].add(nombre)
        for m in n.get("metrics", []):
            v = str(m["value"]).replace(",", "")
            if m["name"] == "number of files read":
                met["archivos_leidos"] += int(v.split()[0])
            elif m["name"] == "number of partitions read":
                met["particiones_leidas"] += int(v.split()[0])
            elif m["name"] == "size of files read":
                total = v.split("\n")[0].split()[-2:] if "total" in v else v.split()[:2]
                num, uni = float(total[0].strip("()")), total[1].strip("()")
                met["bytes_leidos_mb"] += num * {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}.get(uni, 1)
    met["joins"] = ", ".join(sorted(met["joins"])) or "-"
    met["bytes_leidos_mb"] = round(met["bytes_leidos_mb"], 3)
    return met


def tiempos(fn, rep=REP):
    ts = []
    for _ in range(rep):
        t0 = time.perf_counter(); fn(); ts.append(time.perf_counter() - t0)
    return ts


def fila_opt(opt, variante, ts, extra=None):
    return {"optimizacion": opt, "variante": variante, "mediana_s": round(statistics.median(ts), 3),
            "min_s": round(min(ts), 3), "max_s": round(max(ts), 3), "repeticiones": REP,
            **(extra or {})}


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark(S)
    planes = RESULTADOS / DIR / "planes"
    planes.mkdir(parents=True, exist_ok=True)

    trafico = spark.read.parquet(ANALITICA)
    trafico.createOrReplaceTempView("trafico")
    spark.sql("SELECT * FROM trafico WHERE Accident_Occurred = 1").createOrReplaceTempView("accidentes")
    spark.createDataFrame(CATALOGO_CLIMA, ["Weather", "clima_es", "riesgo"]).createOrReplaceTempView("catalogo_clima")
    with medir(S, "calentamiento_jvm", registrar=False):
        for _ in range(2):
            trafico.write.format("noop").mode("overwrite").save()

    # ---------------- Consultas
    resumen_q = []
    for nombre, sql in CONSULTAS.items():
        with medir(S, f"consulta_{nombre}") as m:
            df = spark.sql(sql)
            filas = guardar_csv(df, f"{DIR}/{nombre}.csv")
            m["filas"] = len(filas)
        (planes / f"{nombre}.txt").write_text(sql.strip() + "\n\n" + explain(df), encoding="utf-8")
        resumen_q.append({"consulta": nombre, "filas_resultado": len(filas), "segundos": round(m["segundos"], 3),
                          **ultima_sql(spark)})
    guardar_csv(resumen_q, f"{DIR}/resumen_consultas.csv")

    opt = []
    # ---------------- O1 poda de particiones
    with medir(S, "o1_copia_sin_particion"):
        spark.read.parquet(ANALITICA).write.mode("overwrite").parquet(PLANA)
    sql_rural = ("SELECT Weather, COUNT(*) n, AVG(Actual_Response_Time_min) t FROM {t} "
                 "WHERE Area_Type = 'Rural' AND Accident_Occurred = 1 GROUP BY Weather")
    spark.read.parquet(PLANA).createOrReplaceTempView("trafico_plano")
    for etiqueta, tabla in [("sin_particion", "trafico_plano"), ("particionada_area_type", "trafico")]:
        q = sql_rural.format(t=tabla)
        spark.sql(q).collect()  # calentar
        ts = tiempos(lambda: spark.sql(q).collect())
        met = ultima_sql(spark)
        plan = explain(spark.sql(q), "extended")
        (planes / f"o1_poda_{etiqueta}.txt").write_text(q + "\n\n" + plan, encoding="utf-8")
        pf = next((l.strip() for l in plan.splitlines() if "PartitionFilters" in l), "")
        pf = pf[pf.find("PartitionFilters"):].split("], ")[0] + "]" if pf else "-"
        opt.append(fila_opt("O1 poda de particiones", etiqueta, ts,
                            {"archivos_leidos": met["archivos_leidos"], "bytes_leidos_mb": met["bytes_leidos_mb"],
                             "detalle": pf}))

    # ---------------- O2 cache de la vista reutilizada
    reutiliza = ["q1_clima_zona", "q2_franja_horaria", "q3_superficie_via", "q5_ranking_peores_condiciones"]
    correr_lote = lambda: [spark.sql(CONSULTAS[k]).collect() for k in reutiliza]
    correr_lote()
    ts_sin = tiempos(correr_lote)
    with medir(S, "o2_materializar_cache") as m:
        spark.sql("CACHE TABLE accidentes")
        m["filas"] = spark.table("accidentes").count()
    correr_lote()
    ts_con = tiempos(correr_lote)
    opt.append(fila_opt("O2 cache (4 consultas sobre accidentes)", "sin_cache", ts_sin))
    opt.append(fila_opt("O2 cache (4 consultas sobre accidentes)", "con_cache", ts_con,
                        {"detalle": f"Materializar el cache tardó {m['segundos']:.2f} s una sola vez"}))
    spark.sql("UNCACHE TABLE accidentes")

    # ---------------- O3 broadcast join vs sort-merge join (sobre todas las filas)
    sql_join = ("SELECT {hint} c.clima_es, COUNT(*) n, AVG(t.Congestion_Index) cong FROM trafico t "
                "JOIN catalogo_clima c ON t.Weather = c.Weather GROUP BY c.clima_es")
    for etiqueta, hint, conf in [("sort_merge_join", "/*+ MERGE(c) */", "-1"),
                                 ("broadcast_join", "/*+ BROADCAST(c) */", "10485760")]:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", conf)
        q = sql_join.format(hint=hint)
        spark.sql(q).collect()
        ts = tiempos(lambda: spark.sql(q).collect())
        met = ultima_sql(spark)
        (planes / f"o3_{etiqueta}.txt").write_text(q + "\n\n" + explain(spark.sql(q)), encoding="utf-8")
        opt.append(fila_opt("O3 tipo de join", etiqueta, ts, {"detalle": met["joins"]}))
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

    # ---------------- O4 shuffle.partitions
    sql_pesada = ("SELECT Area_Type, Weather, Road_Condition, franja_horaria, Road_Type, Vehicle_Type, "
                  "COUNT(*) n, AVG(Congestion_Index) c, AVG(Recorded_Speed_kmh) v, SUM(Accident_Occurred) a "
                  "FROM trafico GROUP BY Area_Type, Weather, Road_Condition, franja_horaria, Road_Type, Vehicle_Type")
    for aqe, parts in [("false", 200), ("false", 16), ("false", 4), ("true", 200)]:
        spark.conf.set("spark.sql.adaptive.enabled", aqe)
        spark.conf.set("spark.sql.shuffle.partitions", str(parts))
        spark.sql(sql_pesada).collect()
        ts = tiempos(lambda: spark.sql(sql_pesada).collect())
        sc = spark.sparkContext
        stages = json.loads(urllib.request.urlopen(
            f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete", timeout=30).read())
        ult = sorted(stages, key=lambda s: s["stageId"])[-1]
        opt.append(fila_opt("O4 shuffle.partitions", f"{parts} particiones, AQE={'sí' if aqe == 'true' else 'no'}", ts,
                            {"detalle": f"tareas en la etapa final: {ult['numTasks']}"}))
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    guardar_csv(opt, f"{DIR}/optimizaciones.csv")
    for o in opt:
        print("OPT", o)
    for r in resumen_q:
        print("Q", r)
    spark.read.parquet(PLANA)  # la copia plana se borra al final
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(ORO), spark._jsc.hadoopConfiguration())
    fs.delete(jvm.org.apache.hadoop.fs.Path(PLANA), True)
    cerrar(spark, S)


if __name__ == "__main__":
    main()
