# Imagen del proyecto: la misma de las prácticas 7 y 8 más numpy,
# que Spark MLlib necesita en Python (pyspark.ml importa numpy).
FROM apache/spark:3.5.9-python3
USER root
RUN pip install --no-cache-dir numpy==1.26.4
USER spark
