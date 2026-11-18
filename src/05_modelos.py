"""Etapa 5. Modelos con Spark MLlib.

A) Regresión del tiempo de respuesta (solo filas con accidente), en DOS versiones:
   con y sin Baseline_Expected_Response_Time_min (revisión de fuga del segundo avance).
   Modelos: Regresión Lineal (base), Random Forest y Gradient Boosted Trees.
   Ajuste: CrossValidator de 3 folds con rejillas pequeñas; selección por MAE de validación cruzada.
   Métricas en prueba: MAE, RMSE, R² y tiempo de entrenamiento.
   Criterio de éxito: MAE del modelo < MAE de usar Expected como predicción (mismo conjunto de prueba).
B) Clasificación de Accident_Occurred (todas las filas, ~4 % positivos):
   Regresión Logística (base) y GBT, con pesos de clase. Métricas: AUC ROC, AUC PR, precisión, recall, F1.
C) Importancia de variables (RF y GBT) y revisión de sesgo (MAE por Area_Type, clima y franja horaria).

Ejecutar:  bash scripts/ejecutar.sh src/05_modelos.py
"""
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

import features as FT
from utils_tiempo import LAGO, ORO, SEED, cerrar, crear_spark, guardar_csv, guardar_json, medir

S = "05_modelos"
DIR = "modelos"
MODELOS_HDFS = f"{LAGO}/modelos"


def nombres_params(modelo, grid):
    claves = {p.name for m in grid for p in m}
    return {k: modelo.getOrDefault(k) for k in sorted(claves)}


def construir_regresion(tipo, cats, nums):
    lab = FT.OBJ_REG
    if tipo == "LR":
        est = LinearRegression(featuresCol="features", labelCol=lab, maxIter=100)
        grid = (ParamGridBuilder().addGrid(est.regParam, [0.0, 0.1, 1.0])
                .addGrid(est.elasticNetParam, [0.0, 0.5]).build())
        etapas = FT.etapas_preprocesamiento(cats, nums)
    elif tipo == "RF":
        est = RandomForestRegressor(featuresCol="features_arbol", labelCol=lab, seed=SEED, maxBins=64)
        grid = ParamGridBuilder().addGrid(est.numTrees, [50, 100]).addGrid(est.maxDepth, [5, 10]).build()
        etapas = FT.etapas_arboles(cats, nums)
    else:
        est = GBTRegressor(featuresCol="features_arbol", labelCol=lab, seed=SEED, maxBins=64, stepSize=0.1)
        grid = ParamGridBuilder().addGrid(est.maxIter, [50, 100]).addGrid(est.maxDepth, [3, 5]).build()
        etapas = FT.etapas_arboles(cats, nums)
    return Pipeline(stages=etapas + [est]), est, grid


def importancias(pipeline_model, cats, nums):
    modelo = pipeline_model.stages[-1]
    nombres = [f"{c}" for c in cats] + nums  # etapas_arboles: un índice por categórica + numéricas
    imp = modelo.featureImportances.toArray()
    return sorted([{"variable": n, "importancia": round(float(v), 5)} for n, v in zip(nombres, imp)],
                  key=lambda r: -r["importancia"])


def sesgo(pred, etiqueta_modelo):
    filas = []
    for col in ["Area_Type", "Weather", "franja_horaria"]:
        for r in (pred.groupBy(col).agg(
                F.count("*").alias("n"),
                F.avg(F.abs(F.col("prediction") - F.col(FT.OBJ_REG))).alias("mae_modelo"),
                F.avg(F.col("prediction") - F.col(FT.OBJ_REG)).alias("error_medio_modelo"),
                F.avg(F.abs(F.col(FT.EXPECTED) - F.col(FT.OBJ_REG))).alias("mae_expected"),
                F.avg(FT.OBJ_REG).alias("tiempo_real_medio")).orderBy(col).collect()):
            filas.append({"modelo": etiqueta_modelo, "subgrupo": col, "valor": r[col], "n_prueba": r["n"],
                          "mae_modelo_min": round(r["mae_modelo"], 3),
                          "error_medio_modelo_min": round(r["error_medio_modelo"], 3),
                          "mae_expected_min": round(r["mae_expected"], 3),
                          "tiempo_real_medio_min": round(r["tiempo_real_medio"], 3)})
    return filas


def parte_regresion(spark):
    train = spark.read.parquet(f"{ORO}/regresion_train").cache()
    test = spark.read.parquet(f"{ORO}/regresion_test").cache()
    n_tr, n_te = train.count(), test.count()
    ev = {m: RegressionEvaluator(labelCol=FT.OBJ_REG, predictionCol="prediction", metricName=m)
          for m in ("mae", "rmse", "r2")}

    # Línea base 1: usar Expected como predicción. Línea base 2: predecir la media de entrenamiento.
    media_tr = train.agg(F.avg(FT.OBJ_REG)).first()[0]
    base_exp = test.withColumn("prediction", F.col(FT.EXPECTED))
    base_media = test.withColumn("prediction", F.lit(media_tr))
    lineas_base = [{"modelo": "Expected como predicción", "version": "-",
                    **{m: round(ev[m].evaluate(base_exp), 4) for m in ev}},
                   {"modelo": "Media de entrenamiento", "version": "-",
                    **{m: round(ev[m].evaluate(base_media), 4) for m in ev}}]

    resultados, cv_detalle, imp_filas, mejores = [], [], [], {}
    for version, nums in [("con_expected", FT.NUM_REG_CON), ("sin_expected", FT.NUM_REG_SIN)]:
        for tipo in ("LR", "RF", "GBT"):
            pipe, est, grid = construir_regresion(tipo, FT.CAT_REG, nums)
            cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, evaluator=ev["mae"], numFolds=3,
                                seed=SEED, parallelism=1)  # 2 agotó la memoria (bitácora R12)
            with medir(S, f"cv_regresion_{tipo}_{version}", nota=f"{len(grid)} combinaciones x 3 folds") as m:
                cvm = cv.fit(train)
                m["filas"] = n_tr
            best = cvm.bestModel
            for k, v in nombres_params(best.stages[-1], grid).items():   # mejores parámetros en el estimador
                est.set(est.getParam(k), v)
            t0 = time.perf_counter()
            final = pipe.fit(train)  # un solo ajuste con los mejores parámetros, para medir su tiempo
            t_ajuste = time.perf_counter() - t0
            pred = best.transform(test).cache()
            fila = {"modelo": tipo, "version": version,
                    **{m: round(ev[m].evaluate(pred), 4) for m in ev},
                    "mae_cv": round(min(cvm.avgMetrics), 4),
                    "segundos_cv": round(m["segundos"], 2), "segundos_un_ajuste": round(t_ajuste, 2),
                    "combinaciones": len(grid), "mejores_parametros": str(nombres_params(best.stages[-1], grid))}
            resultados.append(fila)
            print("REG", fila, flush=True)
            for pm, met in zip(grid, cvm.avgMetrics):
                cv_detalle.append({"modelo": tipo, "version": version,
                                   "parametros": str({p.name: v for p, v in pm.items()}), "mae_cv": round(met, 4)})
            if tipo in ("RF", "GBT"):
                for r in importancias(best, FT.CAT_REG, nums):
                    imp_filas.append({"modelo": tipo, "version": version, **r})
            best.write().overwrite().save(f"{MODELOS_HDFS}/regresion_{tipo}_{version}")
            mejores[(tipo, version)] = (fila, pred)
            del final
    # Modelo final = menor MAE de validación cruzada (no se elige con el conjunto de prueba)
    clave_final = min(mejores, key=lambda k: mejores[k][0]["mae_cv"])
    clave_final_sin = min([k for k in mejores if k[1] == "sin_expected"], key=lambda k: mejores[k][0]["mae_cv"])
    sesgo_filas = sesgo(mejores[clave_final][1], f"{clave_final[0]}_{clave_final[1]}")
    sesgo_filas += sesgo(mejores[clave_final_sin][1], f"{clave_final_sin[0]}_{clave_final_sin[1]}")
    # Predicciones de prueba del modelo final (para el dashboard)
    guardar_csv(mejores[clave_final][1].select(
        "Record_ID", "Area_Type", "Weather", "Road_Condition", "franja_horaria", "Time_of_Day", FT.OBJ_REG, FT.EXPECTED,
        F.round("prediction", 3).alias("prediccion")), f"{DIR}/predicciones_regresion_test.csv")

    mae_exp = lineas_base[0]["mae"]
    criterio = {
        "mae_expected_como_prediccion": mae_exp,
        "mae_regresion_lineal_misma_version": next(r["mae"] for r in resultados
                                                   if r["modelo"] == "LR" and r["version"] == clave_final[1]),
        "modelo_final": f"{clave_final[0]} ({clave_final[1]})", "mae_modelo_final": mejores[clave_final][0]["mae"],
        "cumple_mae_menor_que_expected": mejores[clave_final][0]["mae"] < mae_exp,
        "modelo_final_sin_expected": f"{clave_final_sin[0]} ({clave_final_sin[1]})",
        "mae_modelo_final_sin_expected": mejores[clave_final_sin][0]["mae"],
        "cumple_sin_expected": mejores[clave_final_sin][0]["mae"] < mae_exp,
        "filas_entrenamiento": n_tr, "filas_prueba": n_te,
        "seleccion": "Menor MAE de validación cruzada (3 folds) sobre entrenamiento",
    }
    guardar_csv(lineas_base + resultados, f"{DIR}/metricas_regresion.csv",
                ["modelo", "version", "mae", "rmse", "r2", "mae_cv", "segundos_cv", "segundos_un_ajuste",
                 "combinaciones", "mejores_parametros"])
    guardar_csv(cv_detalle, f"{DIR}/cv_regresion_rejilla.csv")
    guardar_csv(imp_filas, f"{DIR}/importancia_variables_regresion.csv")
    guardar_csv(sesgo_filas, f"{DIR}/sesgo_regresion.csv")
    guardar_json(criterio, f"{DIR}/criterio_exito.json")
    print("CRITERIO", criterio, flush=True)
    for _, (_, p) in mejores.items():
        p.unpersist()
    train.unpersist(); test.unpersist()


def parte_clasificacion(spark):
    lab = FT.OBJ_CLF
    train = spark.read.parquet(f"{ORO}/clasificacion_train")
    test = spark.read.parquet(f"{ORO}/clasificacion_test").cache()
    n, n1 = train.count(), train.filter(F.col(lab) == 1).count()
    w1, w0 = n / (2.0 * n1), n / (2.0 * (n - n1))
    train = train.withColumn("peso", F.when(F.col(lab) == 1, w1).otherwise(w0)).cache()
    train.count()
    auc = BinaryClassificationEvaluator(labelCol=lab, rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    resultados, imp_filas, sesgo_filas = [], [], []
    for tipo in ("LogReg", "GBT"):
        if tipo == "LogReg":
            est = LogisticRegression(featuresCol="features", labelCol=lab, weightCol="peso", maxIter=100)
            grid = ParamGridBuilder().addGrid(est.regParam, [0.0, 0.01]).build()
            etapas = FT.etapas_preprocesamiento(FT.CAT_CLF, FT.NUM_CLF)
        else:
            est = GBTClassifier(featuresCol="features_arbol", labelCol=lab, weightCol="peso", seed=SEED,
                                maxBins=64, maxIter=30, stepSize=0.1)
            grid = ParamGridBuilder().addGrid(est.maxDepth, [3, 5]).build()
            etapas = FT.etapas_arboles(FT.CAT_CLF, FT.NUM_CLF)
        pipe = Pipeline(stages=etapas + [est])
        cv = CrossValidator(estimator=pipe, estimatorParamMaps=grid, evaluator=auc, numFolds=3, seed=SEED,
                            parallelism=1)
        with medir(S, f"cv_clasificacion_{tipo}", nota=f"{len(grid)} combinaciones x 3 folds") as m:
            cvm = cv.fit(train)
            m["filas"] = n
        best = cvm.bestModel
        pred = best.transform(test).cache()
        cm = pred.groupBy(lab, "prediction").count().collect()
        c = {(int(r[lab]), int(r["prediction"])): r["count"] for r in cm}
        tp, fp, fn, tn = c.get((1, 1), 0), c.get((0, 1), 0), c.get((1, 0), 0), c.get((0, 0), 0)
        prec = tp / (tp + fp) if tp + fp else 0.0
        rec = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        fila = {"modelo": tipo, "auc_roc": round(auc.evaluate(pred), 4),
                "auc_pr": round(BinaryClassificationEvaluator(labelCol=lab, metricName="areaUnderPR").evaluate(pred), 4),
                "precision": round(prec, 4), "recall": round(rec, 4), "f1": round(f1, 4),
                "accuracy": round((tp + tn) / (tp + tn + fp + fn), 4), "vp": tp, "fp": fp, "fn": fn, "vn": tn,
                "auc_cv": round(max(cvm.avgMetrics), 4), "segundos_cv": round(m["segundos"], 2),
                "mejores_parametros": str(nombres_params(best.stages[-1], grid))}
        resultados.append(fila)
        print("CLF", fila, flush=True)
        if tipo == "GBT":
            for r in importancias(best, FT.CAT_CLF, FT.NUM_CLF):
                imp_filas.append({"modelo": "GBT clasificador", **r})
        for r in (pred.groupBy("Area_Type").agg(
                F.count("*").alias("n"), F.sum(F.col(lab)).alias("positivos"),
                F.sum(((F.col(lab) == 1) & (F.col("prediction") == 1)).cast("int")).alias("vp"),
                F.sum(((F.col(lab) == 0) & (F.col("prediction") == 1)).cast("int")).alias("fp")).collect()):
            sesgo_filas.append({"modelo": tipo, "Area_Type": r["Area_Type"], "n_prueba": r["n"],
                                "positivos": int(r["positivos"]),
                                "recall": round(r["vp"] / r["positivos"], 4) if r["positivos"] else None,
                                "precision": round(r["vp"] / (r["vp"] + r["fp"]), 4) if (r["vp"] + r["fp"]) else None})
        best.write().overwrite().save(f"{MODELOS_HDFS}/clasificacion_{tipo}")
        pred.unpersist()
    base_acc = 1 - test.agg(F.avg(lab)).first()[0]
    guardar_csv(resultados, f"{DIR}/metricas_clasificacion.csv")
    guardar_csv(imp_filas, f"{DIR}/importancia_variables_clasificacion.csv")
    guardar_csv(sesgo_filas, f"{DIR}/sesgo_clasificacion.csv")
    guardar_json({"pesos_clase": {"0": round(w0, 4), "1": round(w1, 4)}, "positivos_entrenamiento": n1,
                  "filas_entrenamiento": n, "accuracy_de_predecir_siempre_0": round(base_acc, 4),
                  "umbral": 0.5}, f"{DIR}/clasificacion_info.json")
    train.unpersist(); test.unpersist()


def main():
    with medir(S, "arranque_spark"):
        spark = crear_spark(S)
    with medir(S, "calentamiento_jvm", registrar=False):
        for _ in range(2):
            spark.read.parquet(f"{ORO}/clasificacion_train").write.format("noop").mode("overwrite").save()
    with medir(S, "parte_regresion_total"):
        parte_regresion(spark)
    with medir(S, "parte_clasificacion_total"):
        parte_clasificacion(spark)
    cerrar(spark, S)


if __name__ == "__main__":
    main()
