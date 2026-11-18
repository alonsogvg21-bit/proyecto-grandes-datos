"""Etapa 1. Ingesta: CSV (HDFS) -> capa Bronce (Parquet en HDFS).

1. Lectura con esquema explícito (StructType) y comparación con inferSchema.
2. Tabla de fuentes heterogéneas (de dónde vendría cada grupo de columnas en un sistema real).
3. SIMULACIÓN: clima en JSON Lines + resto en CSV, integrados con un join por Record_ID.
4. Bronce: copia fiel + columnas de control (fecha_ingesta, archivo_origen) y validación.
5. Diccionario de datos.
6. Comparación CSV vs Parquet (tamaño en HDFS y tiempo de lectura).

Ejecutar:  bash scripts/ejecutar.sh src/01_ingesta.py
"""
import statistics
import time

from pyspark.sql import functions as F
from pyspark.sql import types as T

from utils_tiempo import (BRONCE, HDFS, LAGO, RAW_CSV, crear_spark, guardar_csv,
                          guardar_json, medir, cerrar)

S = "01_ingesta"
SIM = f"{LAGO}/raw/simulacion"

# ---------------------------------------------------------------- 1. Esquema explícito
ESQUEMA = T.StructType([
    T.StructField("Record_ID", T.StringType(), False),
    T.StructField("Timestamp", T.TimestampType()),
    T.StructField("Date", T.DateType()),
    T.StructField("Hour", T.IntegerType()),
    T.StructField("Month", T.IntegerType()),
    T.StructField("Day_of_Week", T.StringType()),
    T.StructField("Time_of_Day", T.StringType()),
    T.StructField("Is_Holiday", T.IntegerType()),
    T.StructField("Area_Type", T.StringType()),
    T.StructField("Road_Type", T.StringType()),
    T.StructField("Intersection_Type", T.StringType()),
    T.StructField("Speed_Limit_kmh", T.IntegerType()),
    T.StructField("Weather", T.StringType()),
    T.StructField("Road_Condition", T.StringType()),
    T.StructField("Visibility_m", T.DoubleType()),
    T.StructField("Congestion_Index", T.DoubleType()),
    T.StructField("Vehicle_Type", T.StringType()),
    T.StructField("Driver_Age", T.DoubleType()),
    T.StructField("Driver_Experience_yrs", T.DoubleType()),
    T.StructField("Vehicle_Age_yrs", T.DoubleType()),
    T.StructField("Recorded_Speed_kmh", T.DoubleType()),
    T.StructField("Baseline_Expected_Response_Time_min", T.DoubleType()),
    T.StructField("Accident_Occurred", T.IntegerType()),
    T.StructField("Collision_Type", T.StringType()),
    T.StructField("Vehicles_Involved", T.IntegerType()),
    T.StructField("Accident_Severity", T.StringType()),
    T.StructField("Dispatch_Priority", T.StringType()),
    T.StructField("Actual_Response_Time_min", T.DoubleType()),
    T.StructField("Road_Closure_Duration_min", T.DoubleType()),
])
OPC_CSV = {"header": "true", "mode": "PERMISSIVE",
           "timestampFormat": "yyyy-MM-dd HH:mm:ss.SSSSSSSSS", "dateFormat": "yyyy-MM-dd"}

FUENTE = {  # grupo de columnas -> fuente de un sistema real
    "despacho_cad": ["Record_ID", "Timestamp", "Date", "Hour", "Month", "Day_of_Week", "Time_of_Day",
                     "Is_Holiday", "Baseline_Expected_Response_Time_min", "Accident_Occurred", "Collision_Type",
                     "Vehicles_Involved", "Accident_Severity", "Dispatch_Priority", "Actual_Response_Time_min",
                     "Road_Closure_Duration_min"],
    "clima": ["Weather", "Visibility_m"],
    "infraestructura_vial": ["Area_Type", "Road_Type", "Intersection_Type", "Speed_Limit_kmh", "Road_Condition"],
    "trafico_sensores": ["Congestion_Index", "Recorded_Speed_kmh"],
    "conductor_vehiculo": ["Vehicle_Type", "Driver_Age", "Driver_Experience_yrs", "Vehicle_Age_yrs"],
}
FUENTES_REALES = [
    {"fuente": "clima", "formato_real": "API REST en JSON (servicio meteorológico)",
     "extraccion": "Petición periódica a la API (cada 5-15 min) o JSON Lines en el data lake; spark.read.json",
     "frecuencia": "Minutos"},
    {"fuente": "infraestructura_vial", "formato_real": "Base de datos relacional o catálogo GIS (shapefile/GeoJSON)",
     "extraccion": "Lectura JDBC (spark.read.jdbc) o exportación periódica a CSV/Parquet",
     "frecuencia": "Cambia poco (semanas/meses)"},
    {"fuente": "trafico_sensores", "formato_real": "Flujo de eventos de sensores y cámaras (mensajes JSON/Avro)",
     "extraccion": "Apache Kafka + Spark Structured Streaming (readStream)", "frecuencia": "Segundos"},
    {"fuente": "conductor_vehiculo", "formato_real": "Registro vehicular / base de datos de licencias",
     "extraccion": "Lectura JDBC o archivos CSV exportados por la dependencia", "frecuencia": "Días"},
    {"fuente": "despacho_cad", "formato_real": "Sistema CAD/911 (base de datos transaccional + eventos)",
     "extraccion": "Captura de cambios (CDC) o eventos de cada llamada hacia Kafka; histórico por JDBC",
     "frecuencia": "Cada llamada (segundos)"},
]

DESCRIPCION = {
    "Record_ID": "Identificador único del registro",
    "Timestamp": "Fecha y hora del registro (precisión de nanosegundos en el CSV; Spark guarda microsegundos)",
    "Date": "Fecha del registro",
    "Hour": "Hora del día (0-23)",
    "Month": "Mes (1-12)",
    "Day_of_Week": "Día de la semana en inglés",
    "Time_of_Day": "Franja horaria que ya trae el dataset (Morning Peak, Evening Peak, Night, etc.)",
    "Is_Holiday": "1 si es día festivo, 0 si no (en el segundo avance: Holiday_Indicator)",
    "Area_Type": "Tipo de zona: Urban, Suburban o Rural",
    "Road_Type": "Clasificación de la vía (en el segundo avance: Road_Classification)",
    "Intersection_Type": "Tipo de intersección; 'None' significa que no hay intersección",
    "Speed_Limit_kmh": "Límite de velocidad de la vía en km/h",
    "Weather": "Condición del clima",
    "Road_Condition": "Estado de la superficie de la vía (en el segundo avance: Road_Surface)",
    "Visibility_m": "Visibilidad en metros",
    "Congestion_Index": "Índice de congestión del tráfico (0-100)",
    "Vehicle_Type": "Tipo de vehículo registrado",
    "Driver_Age": "Edad del conductor en años",
    "Driver_Experience_yrs": "Años de experiencia del conductor (en el segundo avance: Driving_Experience)",
    "Vehicle_Age_yrs": "Antigüedad del vehículo en años",
    "Recorded_Speed_kmh": "Velocidad registrada del vehículo en km/h",
    "Baseline_Expected_Response_Time_min": "Tiempo de respuesta esperado que estima el dataset, en minutos (en el segundo avance: Expected_Response_Time)",
    "Accident_Occurred": "1 si ocurrió un accidente, 0 si no",
    "Collision_Type": "Tipo de colisión; 'None' cuando no hubo accidente",
    "Vehicles_Involved": "Número de vehículos involucrados (0 sin accidente)",
    "Accident_Severity": "Severidad del accidente; 'No Accident' cuando no hubo",
    "Dispatch_Priority": "Prioridad asignada al despacho; 'N/A' cuando no hubo accidente",
    "Actual_Response_Time_min": "Tiempo real de respuesta en minutos (variable objetivo; 0 cuando no hubo accidente)",
    "Road_Closure_Duration_min": "Duración del cierre de la vía en minutos (se conoce después del evento)",
    "fecha_ingesta": "Columna de control: momento en que se cargó el registro a Bronce",
    "archivo_origen": "Columna de control: archivo de HDFS del que salió el registro",
}


def tamano_hdfs(spark, ruta):
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(HDFS), spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(jvm.org.apache.hadoop.fs.Path(ruta)).getLength()


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark("01_ingesta")

    # --- 1. inferSchema vs esquema explícito (lectura completa con write noop)
    # Calentamiento: la primera acción de cada aplicación incluye arrancar el ejecutor y el JIT
    # de la JVM (~15 s, ver bitácora R9); no se registra para no sesgar la comparación.
    with medir(S, "calentamiento_jvm", registrar=False):
        for _ in range(2):  # dos lecturas: los picos aparecían también en la 2a y 3a lectura (bitácora R10)
            spark.read.schema(ESQUEMA).options(**OPC_CSV).csv(RAW_CSV).write.format("noop").mode("overwrite").save()
    df = spark.read.schema(ESQUEMA).options(**OPC_CSV).csv(RAW_CSV)
    t_inf, t_exp = [], []
    for _ in range(3):  # se alternan para que ninguno se beneficie de ir después
        t0 = time.perf_counter()
        df_inf = spark.read.options(header="true", inferSchema="true").csv(RAW_CSV)
        df_inf.write.format("noop").mode("overwrite").save()
        t_inf.append(time.perf_counter() - t0)
        t0 = time.perf_counter()
        spark.read.schema(ESQUEMA).options(**OPC_CSV).csv(RAW_CSV).write.format("noop").mode("overwrite").save()
        t_exp.append(time.perf_counter() - t0)
    comparacion = [
        {"metodo": "inferSchema", "segundos_mediana": round(statistics.median(t_inf), 3),
         "repeticiones": [round(x, 3) for x in t_inf]},
        {"metodo": "esquema_explicito", "segundos_mediana": round(statistics.median(t_exp), 3),
         "repeticiones": [round(x, 3) for x in t_exp]},
    ]
    from utils_tiempo import registrar_tiempo
    registrar_tiempo(S, "lectura_csv_inferSchema_mediana3", statistics.median(t_inf), 200000)
    registrar_tiempo(S, "lectura_csv_esquema_explicito_mediana3", statistics.median(t_exp), 200000)
    tipos_inf = dict(df_inf.dtypes)
    diferencias = [{"columna": c, "tipo_explicito": t, "tipo_inferSchema": tipos_inf[c]}
                   for c, t in df.dtypes if tipos_inf.get(c) != t]
    guardar_csv(comparacion, "ingesta_inferschema_vs_explicito.csv")
    guardar_csv(diferencias, "ingesta_diferencias_tipos.csv", ["columna", "tipo_explicito", "tipo_inferSchema"])

    # --- 2. Fuentes heterogéneas
    filas_fuentes = []
    for f in FUENTES_REALES:
        cols = FUENTE[f["fuente"]]
        filas_fuentes.append({**f, "n_columnas": len(cols), "columnas": " | ".join(cols)})
    guardar_csv(filas_fuentes, "fuentes_heterogeneas.csv")

    # --- 3. SIMULACIÓN: dos formatos (JSON Lines + CSV) integrados con join
    cols_clima = ["Record_ID"] + FUENTE["clima"]
    cols_resto = [c for c in df.columns if c not in FUENTE["clima"]]
    with medir(S, "sim_exportar_json_csv"):
        df.select(*cols_clima).write.mode("overwrite").json(f"{SIM}/clima_jsonl")
        df.select(*cols_resto).write.mode("overwrite").options(
            header="true", timestampFormat="yyyy-MM-dd HH:mm:ss.SSSSSS").csv(f"{SIM}/resto_csv")
    with medir(S, "sim_leer_y_unir_join") as m:
        esq_clima = T.StructType([ESQUEMA[c] for c in cols_clima])
        esq_resto = T.StructType([ESQUEMA[c] for c in cols_resto])
        clima = spark.read.schema(esq_clima).json(f"{SIM}/clima_jsonl")
        resto = (spark.read.schema(esq_resto)
                 .options(header="true", timestampFormat="yyyy-MM-dd HH:mm:ss.SSSSSS").csv(f"{SIM}/resto_csv"))
        unido = resto.join(clima, "Record_ID", "inner").select(*df.columns)
        n_unido = unido.count()
        m["filas"] = n_unido
    diferencia = unido.exceptAll(df).count() + df.exceptAll(unido).count()
    # El join multiplica los Record_ID repetidos (k copias -> k*k filas). Se repite sin duplicados exactos:
    unido_dedup = (resto.dropDuplicates().join(clima.dropDuplicates(), "Record_ID").select(*df.columns))
    n_unido_dedup = unido_dedup.count()
    diferencia_dedup = unido_dedup.exceptAll(df.dropDuplicates()).count() + df.dropDuplicates().exceptAll(unido_dedup).count()
    guardar_json({"es_simulacion": True,
                  "descripcion": "Las columnas de clima se exportaron a JSON Lines y el resto a CSV; luego se "
                                 "leyeron por separado y se unieron con un join por Record_ID.",
                  "ruta_json": f"{SIM}/clima_jsonl", "ruta_csv": f"{SIM}/resto_csv",
                  "columnas_json": cols_clima, "n_columnas_csv": len(cols_resto),
                  "filas_unidas": n_unido, "filas_distintas_vs_original": diferencia,
                  "nota_duplicados": "Los Record_ID repetidos (filas duplicadas exactas) se multiplican en el "
                                     "join: cada ID con 2 copias genera 4 filas.",
                  "filas_unidas_sin_duplicados": n_unido_dedup,
                  "filas_distintas_vs_original_sin_duplicados": diferencia_dedup,
                  "segundos_join": round(m["segundos"], 3)}, "simulacion_fuentes.json")

    # --- 4. Bronce
    with medir(S, "escritura_bronce_parquet") as m:
        bronce = (df.withColumn("fecha_ingesta", F.current_timestamp())
                    .withColumn("archivo_origen", F.input_file_name()))
        bronce.write.mode("overwrite").parquet(BRONCE)
    b = spark.read.parquet(BRONCE)
    with medir(S, "validacion_bronce") as m:
        n = b.count()
        m["filas"] = n
        nulos = b.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in b.columns]).first().asDict()
        n_ids = b.select("Record_ID").distinct().count()
    tipos_ok = all(dict(b.dtypes)[f.name] == f.dataType.simpleString() for f in ESQUEMA)
    validacion = {
        "filas_esperadas": 200000, "filas_obtenidas": n, "filas_ok": n == 200000,
        "columnas_datos_esperadas": 29, "columnas_datos_obtenidas": len(df.columns),
        "columnas_control": ["fecha_ingesta", "archivo_origen"], "columnas_totales_bronce": len(b.columns),
        "columnas_ok": len(df.columns) == 29, "tipos_coinciden_con_esquema": tipos_ok,
        "record_id_unicos": n_ids, "nulos_por_columna": nulos, "nulos_totales_datos":
            sum(v for k, v in nulos.items() if k in df.columns),
        "timestamps_nulos_por_formato": nulos["Timestamp"],
        "tipos": dict(b.dtypes), "ruta_bronce": BRONCE,
        "archivos_parquet": len(spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI(HDFS), spark._jsc.hadoopConfiguration()).listStatus(
            spark._jvm.org.apache.hadoop.fs.Path(BRONCE))) - 1,
    }
    guardar_json(validacion, "validacion_ingesta.json")

    # --- 5. Diccionario de datos
    ejemplo = b.first().asDict()
    num = [c for c, t in b.dtypes if t in ("int", "double")]
    est = b.select([F.min(c).alias(f"min_{c}") for c in num] + [F.max(c).alias(f"max_{c}") for c in num]
                   + [F.countDistinct(c).alias(f"nd_{c}") for c in b.columns if c != "fecha_ingesta"]).first().asDict()
    dicc = []
    for c, t in b.dtypes:
        if c in FUENTE["clima"]:
            fuente = "clima"
        else:
            fuente = next((k for k, v in FUENTE.items() if c in v), "control")
        dicc.append({"columna": c, "tipo_spark": t, "fuente": fuente, "descripcion": DESCRIPCION.get(c, ""),
                     "ejemplo": str(ejemplo[c])[:60], "pct_nulos": round(100 * nulos[c] / n, 4),
                     "valores_distintos": est.get(f"nd_{c}", ""),
                     "minimo": est.get(f"min_{c}", ""), "maximo": est.get(f"max_{c}", "")})
    guardar_csv(dicc, "diccionario_datos.csv")

    # --- 6. CSV vs Parquet: tamaño y tiempo de lectura (3 repeticiones, mediana)
    def tiempo_lectura(fn):
        ts = []
        for _ in range(3):
            t0 = time.perf_counter()
            fn().agg(F.avg("Actual_Response_Time_min"), F.count("*")).collect()
            ts.append(time.perf_counter() - t0)
        return ts
    t_csv_todo = []
    for _ in range(3):
        t0 = time.perf_counter()
        spark.read.schema(ESQUEMA).options(**OPC_CSV).csv(RAW_CSV).write.format("noop").mode("overwrite").save()
        t_csv_todo.append(time.perf_counter() - t0)
    t_pq_todo = []
    for _ in range(3):
        t0 = time.perf_counter()
        spark.read.parquet(BRONCE).write.format("noop").mode("overwrite").save()
        t_pq_todo.append(time.perf_counter() - t0)
    t_csv_col = tiempo_lectura(lambda: spark.read.schema(ESQUEMA).options(**OPC_CSV).csv(RAW_CSV))
    t_pq_col = tiempo_lectura(lambda: spark.read.parquet(BRONCE))
    comp = [
        {"formato": "CSV", "tamano_mb": round(tamano_hdfs(spark, RAW_CSV) / 2**20, 2),
         "lectura_completa_s_mediana": round(statistics.median(t_csv_todo), 3),
         "agregado_1_columna_s_mediana": round(statistics.median(t_csv_col), 3),
         "repeticiones_completa": [round(x, 3) for x in t_csv_todo], "repeticiones_1col": [round(x, 3) for x in t_csv_col]},
        {"formato": "Parquet (snappy, Bronce)", "tamano_mb": round(tamano_hdfs(spark, BRONCE) / 2**20, 2),
         "lectura_completa_s_mediana": round(statistics.median(t_pq_todo), 3),
         "agregado_1_columna_s_mediana": round(statistics.median(t_pq_col), 3),
         "repeticiones_completa": [round(x, 3) for x in t_pq_todo], "repeticiones_1col": [round(x, 3) for x in t_pq_col]},
    ]
    guardar_csv(comp, "comparacion_csv_parquet.csv")
    for k in ("lectura_completa_s_mediana", "agregado_1_columna_s_mediana"):
        print(k, "CSV", comp[0][k], "Parquet", comp[1][k])
    print("tamano MB CSV", comp[0]["tamano_mb"], "Parquet", comp[1]["tamano_mb"])
    print("validacion", {k: validacion[k] for k in ("filas_obtenidas", "columnas_datos_obtenidas",
                                                    "tipos_coinciden_con_esquema", "nulos_totales_datos",
                                                    "record_id_unicos")})
    print("simulacion join filas", n_unido, "diferencias", diferencia,
          "| sin duplicados", n_unido_dedup, "diferencias", diferencia_dedup)
    print("inferSchema vs explicito", comparacion)
    cerrar(spark, S)


if __name__ == "__main__":
    main()
