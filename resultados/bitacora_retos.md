# Bitácora de retos técnicos

Registro de los problemas reales que aparecieron durante la ejecución del pipeline.
Formato: qué pasó, cómo se notó, qué se hizo y tiempo antes/después (cuando aplica).

---

## R1. Ruta del proyecto con espacios, acentos y dentro de OneDrive
- **Fecha:** 2026-11-17
- **Qué pasó:** el proyecto estaba en `C:\Users\ponil\OneDrive - Instituto Tecnológico de Zacatepec\Documentos\proyecto-grandes-datos`. La ruta tiene espacios y acentos ("Tecnológico"), y la carpeta la sincroniza OneDrive.
- **Cómo se notó:** en la revisión del entorno, antes de ejecutar Spark. Hadoop maneja mal las rutas con espacios y caracteres no ASCII. Además, Spark crea muchos archivos temporales (`_temporary`, `.crc`, `_SUCCESS`, puntos de control de streaming), y OneDrive los intentaría subir y podría bloquearlos mientras se escriben.
- **Qué se hizo:** se copió el proyecto (PDF y CSV) a `C:\proyectos\proyecto-grandes-datos`, una ruta sin espacios, sin acentos y fuera de OneDrive. Se verificó que el CSV copiado tiene el mismo hash SHA-256 que el original. Todo el trabajo (venv, Git y la carpeta que se monta en los contenedores) se hace desde esa ruta.
- **Tiempo:** no aplica (medida preventiva).

## R2. JAVA_HOME apuntaba a un JDK que no existe
- **Fecha:** 2026-11-17
- **Qué pasó:** la variable `JAVA_HOME` del sistema tenía el valor `C:\Program Files\Eclipse Adoptium\jdk-17.0.x.x-hotspot`, una ruta de ejemplo que nunca se completó. El único JDK instalado en Windows es `jdk-21.0.8.9-hotspot`.
- **Cómo se notó:** al generar el primer `resultados/entorno.json` no se pudo ejecutar `java -version` usando `JAVA_HOME`.
- **Qué se hizo:** se definió `JAVA_HOME` a nivel de usuario con la ruta del JDK 21.
- **Consecuencia:** al principio se probó PySpark 4.0.1 con Java 21 directamente en Windows. Ese camino se abandonó por el reto R4, y el procesamiento pasó al clúster Docker, que usa el Java 11 de la imagen oficial `apache/spark:3.5.9`. El Java de Windows ya no interviene en el pipeline.

## R3. Arranque lento de la SparkSession en Windows
- **Fecha:** 2026-11-17
- **Qué pasó:** la primera SparkSession en Windows (PySpark 4.0.1, `local[*]`) tardó **41.03 s** en arrancar.
- **Cómo se notó:** se midió con `time.time()` en el script de prueba.
- **Qué se hizo:** con el cambio al clúster Docker (R4), la SparkSession del driver en `spark-master` arrancó en **4.67 s** en la primera prueba y en **4.58 s** en la segunda.
- **Tiempo antes/después:** 41.03 s → 4.67 s.

## R4. Spark no podía escribir Parquet en Windows sin winutils — RESUELTO
- **Fecha:** 2026-11-17
- **Qué pasó:** al escribir un DataFrame de prueba en Parquet con PySpark 4.0.1 en Windows, Spark falló con
  `java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset`.
- **Cómo se notó:** en la prueba de humo (`spark.range(1000).write.parquet(...)`), antes de procesar el dataset.
- **Causa:** Spark usa las librerías de Hadoop para escribir archivos. En Windows, Hadoop necesita dos archivos nativos (`winutils.exe` y `hadoop.dll`) que no vienen con PySpark. Son binarios de un repositorio comunitario, no de Apache, y se decidió no instalarlos.
- **Solución:** se usó el **clúster Linux en Docker** de las prácticas 7 y 8 (Spark 3.5.9 Standalone + HDFS 3.3.6) en lugar de winutils. Todo el procesamiento con Spark se lanza con `spark-submit` desde `spark-master` y el data lake vive en HDFS (`/bigdata/proyecto`). En Linux, Hadoop no necesita winutils.
- **Verificación:** la misma prueba (`spark.range(1000)` → Parquet en `hdfs://host.docker.internal:8020/bigdata/proyecto/streaming/_smoke_parquet` → lectura) devolvió 1000 filas sin errores.
- **Consecuencia:** el venv de Windows ya no tiene `pyspark` ni `py4j`. Solo se usa para gráficas, Streamlit, python-docx y Playwright.

## R5. La imagen oficial de Spark no trae numpy (necesario para MLlib)
- **Fecha:** 2026-11-17
- **Qué pasó:** en `spark-master` y `spark-worker` (`apache/spark:3.5.9-python3`), `import numpy` dio `ModuleNotFoundError`. `pyspark.ml` importa numpy, así que MLlib no funcionaría desde Python.
- **Cómo se notó:** en la inspección del clúster (`docker exec ... python3 -c "import numpy"`).
- **Qué se hizo:** se creó una imagen propia, `docker/Dockerfile` (`FROM apache/spark:3.5.9-python3` + `numpy==1.26.4`), etiquetada `proyecto-spark:3.5.9-numpy`. Se usa con un archivo de sobrescritura (`docker/docker-compose.proyecto.yml`) que no modifica el `docker-compose.yml` de las prácticas (además se respaldó como `docker-compose.yml.backup`). Así numpy no se pierde al recrear los contenedores, como pasaría con un `pip install` suelto.
- **Verificación:** `numpy 1.26.4` en `spark-master` y `spark-worker`.

## R6. Git Bash convierte las rutas de HDFS en rutas de Windows
- **Fecha:** 2026-11-17
- **Qué pasó:** `docker exec hadoop-namenode hdfs dfs -ls /bigdata` falló con `No FileSystem for scheme "C"`.
- **Causa:** Git Bash (MSYS) convierte los argumentos que empiezan con `/` en rutas de Windows (`C:/Program Files/Git/bigdata`) antes de pasarlos a Docker.
- **Qué se hizo:** se exporta `MSYS_NO_PATHCONV=1` en `scripts/ejecutar.sh` y en los comandos de HDFS.

## R7. `--py-files` cambia la ubicación del módulo de utilidades
- **Fecha:** 2026-11-17
- **Qué pasó:** al guardar un resultado, el driver intentó escribir en `/tmp/resultados/_smoke.txt` en lugar de `/opt/proyecto/resultados/`.
- **Causa:** `spark-submit --py-files` copia `utils_tiempo.py` a una carpeta temporal, y la ruta raíz del proyecto se calculaba con `__file__`.
- **Qué se hizo:** la raíz quedó fija en `/opt/proyecto` (configurable con la variable `PROYECTO_RAIZ`). En la segunda prueba se escribió bien en la carpeta compartida con Windows.

## R8. La variable objetivo vale 0 en el 95.9 % de las filas
- **Fecha:** 2026-11-17
- **Qué pasó:** `Actual_Response_Time_min` vale 0.0 en 191,769 de 200,000 filas: todas las filas sin accidente (`Accident_Occurred = 0`).
- **Cómo se notó:** en la revisión inicial del CSV, antes de programar.
- **Qué se hizo:** cambio al plan acordado con el equipo. El ETL, las consultas y la escalabilidad usan las 200,000 filas. La regresión del tiempo de respuesta usa solo las 8,231 filas con accidente. Se agregó un clasificador de `Accident_Occurred` con las 200,000 filas.

## R9. La primera acción de cada aplicación tarda mucho más (calentamiento)
- **Fecha:** 2026-11-17
- **Qué pasó:** en la primera corrida de `01_ingesta.py`, la lectura con inferSchema (la primera acción) tardó 56.97 s y la de esquema explícito 37.51 s. En una prueba aislada, la misma lectura tardó 15.30 s la primera vez y 2.24-2.38 s las siguientes.
- **Cómo se notó:** la comparación inferSchema vs esquema explícito salía sesgada a favor del que se ejecutaba después.
- **Qué se hizo:** cada script hace lecturas de calentamiento que no se registran, y las comparaciones alternan los métodos con 3 repeticiones y usan la mediana. Resultado justo (corrida con HDFS por IP): inferSchema 2.48 s vs esquema explícito 1.00 s (mediana de 3).

## R10. Pausas de ~8-10 s al hablar con HDFS a través de Windows — RESUELTO
- **Fecha:** 2026-11-17
- **Qué pasó:** la escritura de Bronce tardaba 39-41 s en todas las corridas de `01_ingesta.py`, aunque una escritura idéntica aislada tardaba 2.7-3.6 s. El tiempo de GC era menor a 0.6 s, así que no era falta de memoria.
- **Cómo se notó:** con las métricas por etapa (API REST del driver, `resultados/metricas_spark/`) y el log INFO del driver se vieron tres pausas de 8-10 s: en el driver antes de lanzar el trabajo, en el ejecutor antes de abrir el archivo y en el commit. El NameNode mostró además avisos `BLOCK* ... is COMMITTED but not COMPLETE(numNodes= 0 < minimum = 1)`.
- **Causa encontrada:** los contenedores de Spark están en la red `spark-net` y HDFS en `hdfs-cluster_default`. Desde `spark-net`, la búsqueda inversa de la IP del DataNode (172.19.0.3) tarda 4-8 s y falla, y resolver el nombre `namenode` tarda 8 s y falla. Desde un contenedor temporal conectado a la red de HDFS, las mismas búsquedas tardan 0.001-0.026 s.
- **Pruebas intermedias (lectura del CSV de 36 MB, 8 repeticiones, mediana):** por nombre (`host.docker.internal`) 2.26 y 2.37 s; por IP interna del DataNode 1.15 y 1.07 s; archivo local 1.40 s. La ruta por IP es más rápida, pero en ambos modos aparecieron picos de 17-27 s.
- **Primer intento (no bastó):** se conectaron también los contenedores de Spark a la red `hdfs-cluster_default` desde el archivo de sobrescritura del proyecto (aprobado por el equipo; el `docker-compose.yml` de las prácticas no cambió). Las búsquedas DNS bajaron a 0.001-0.012 s, pero la escritura de Bronce siguió en 35.95 s. El log de auditoría del NameNode mostró que todas las llamadas seguían llegando desde `172.19.0.1` (la puerta de enlace): las RPC al NameNode todavía pasaban por la redirección de puertos de Docker Desktop en Windows, porque la URL era `hdfs://host.docker.internal:8020`.
- **Solución final:** la URL de HDFS del proyecto cambió a `hdfs://namenode:8020` (variable `HDFS_URL`), y el cliente usa la IP interna del DataNode (`dfs.client.use.datanode.hostname=false`). Ahora las llamadas llegan directo desde los contenedores de Spark (172.19.0.4 y 172.19.0.5). Las prácticas siguen usando `host.docker.internal`, que sirve cuando HDFS está en otra computadora.
- **Tiempo antes/después (corridas completas de `01_ingesta.py`):**

| Medición | Antes (host.docker.internal) | Después (namenode + red HDFS) |
|---|---|---|
| Escritura de Bronce | 39.35 / 41.49 / 39.60 / 41.42 / 33.12 / 35.66 / 35.95 s | 4.67 / 4.63 s |
| Calentamiento (2 lecturas) | 28.23 / 74.18 / 46.58 / 36.89 s | 12.29 / 11.38 s |
| Validación de Bronce | 7.35 / 4.10 / 9.37 / 5.92 s | 3.18 / 2.91 s |

- **Evidencia:** `resultados/diagnostico/` (tiempos y métricas por etapa de antes y después) y los logs del NameNode con `COMMITTED but not COMPLETE`.

## R11. Con 200,000 filas, la poda de particiones ahorra lectura pero no tiempo medible
- **Fecha:** 2026-11-18
- **Qué pasó:** en la optimización O1 (consulta filtrada por `Area_Type = 'Rural'`), la tabla particionada leyó 1 archivo y 1.51 MB contra 2 archivos y 7.40 MB de la tabla sin particionar, en las dos corridas. Pero el tiempo cambió de sentido: en la primera corrida la particionada fue más lenta (0.408 s contra 0.286 s, medianas de 5) y en la corrida final más rápida (0.268 s contra 0.366 s).
- **Cómo se notó:** al comparar `resultados/consultas_sql/optimizaciones.csv` de las dos corridas.
- **Interpretación:** con datos de unos 7 MB, el costo fijo de planear y lanzar cada consulta (cerca de 0.3 s) pesa más que la lectura, así que la diferencia de tiempo es ruido. El ahorro que sí se sostiene es de datos leídos (−80 %).
- **Qué se hizo:** en el reporte se presenta el ahorro de lectura como el resultado de O1, y la comparación de tiempo se repite con los volúmenes 2x y 5x en la etapa de escalabilidad.

## R12. El sistema mató al driver por falta de memoria al entrenar Random Forest
- **Fecha:** 2026-11-18
- **Qué pasó:** en el primer intento de `05_modelos.py`, la regresión lineal terminó (validación cruzada en 29.53 s), pero en cuanto empezó Random Forest (rejilla con 100 árboles y profundidad 10) la salida se detuvo. La aplicación quedó como FINISHED después de 526 s sin ningún error de Python.
- **Cómo se notó:** `docker inspect` mostró `OOMKilled=true` en `spark-master` y en `spark-worker`, y el proceso Python del driver quedó como `<defunct>`. El muestreo de `docker stats` se detuvo a los ~1.5 min, con ~2.9 GiB usados de 3.42 GiB. Evidencia: `resultados/diagnostico/05_modelos_intento1_oom.log` y `memoria_05_intento1_oom.csv`.
- **Problema adicional:** `scripts/ejecutar.sh` devolvió código 0 aunque la aplicación había fallado, porque el código de salida se perdía en la tubería (`| tee`).
- **Qué se hizo:**
  1. `CrossValidator(parallelism=1)`: con `parallelism=2` se entrenaban dos modelos al mismo tiempo, lo que duplica la memoria del driver y del ejecutor.
  2. Cada script imprime `[fin] ok` al cerrar bien, y `ejecutar.sh` termina con error si falta la marca.
- **Segundo intento (con `parallelism=1`):** volvió a fallar. `Lost executor 0 on spark-worker: Command exited with code 137` (el sistema mató al ejecutor por falta de memoria) al entrenar Random Forest. Además, la validación cruzada de la regresión lineal tardó **143.30 s contra 29.53 s del primer intento**: la presión de memoria vuelve todo más lento sin dar error. Se detuvo la corrida para no usar tiempos contaminados. En ese momento Windows tenía solo 597 MB libres. La marca `[fin] ok` permitió que `ejecutar.sh` detectara el fallo.
- **Solución final:** se subió la memoria de la VM de WSL2/Docker con `C:\Users\ponil\.wslconfig` (`memory=4608MB`, `swap=2GB`) y se reinició con `wsl --shutdown`. La primera versión del archivo no se aplicó: tenía comentarios con acentos y el valor decimal `4.5GB`, y la VM siguió en 3.42 GiB. Al reescribirlo solo con ASCII y el valor entero `4608MB`, la VM quedó en **4.31 GiB**. HDFS siguió HEALTHY (0 bloques perdidos) y los datos de Oro quedaron intactos. A Windows le quedaron ~808 MB libres con los servicios en reposo.

## R13. Dos redes de Docker hicieron que el driver no encontrara al ejecutor
- **Fecha:** 2026-11-18
- **Qué pasó:** con la VM ya en 4.31 GiB, `05_modelos.py` terminó la regresión lineal (validación cruzada en 41.64 s) y al entrenar Random Forest se atascó en reintentos: `RetryingBlockTransferor: Exception while beginning fetch` y `Connection refused: spark-worker/172.19.0.5:45205`. No hubo falta de memoria (`OOMKilled=false`).
- **Causa:** por la solución de R10, `spark-worker` estaba en dos redes (`spark-net` 172.20.0.2 y `hdfs-cluster_default` 172.19.0.5). El ejecutor escucha en la IP con la que el contenedor se resuelve a sí mismo (172.20.0.2), pero desde `spark-master` el nombre `spark-worker` se resolvía a 172.19.0.5. Antes del reinicio de WSL, el orden de las IP coincidía por casualidad, y por eso las etapas 1 a 4 funcionaron.
- **Cómo se notó:** con `socket.gethostbyname` desde cada contenedor y la lista de puertos en escucha (`/proc/net/tcp`) del worker.
- **Qué se hizo:** se detuvo la corrida (log en `resultados/diagnostico/05_modelos_intento3_red.log`).
- **Solución:** con aprobación del equipo, en `docker/docker-compose.proyecto.yml` los contenedores de Spark del proyecto quedaron **solo** en la red `hdfs-cluster_default` (`networks: !override [hdfs-net]`). Así cada nombre tiene una sola IP: `spark-worker` se resuelve a 172.19.0.5 tanto desde el master como desde sí mismo, y Spark sigue llegando directo a HDFS (solución de R10). El `docker-compose.yml` de las prácticas no cambió.
- **Resultado:** `05_modelos.py` terminó completo (`[fin] ok`): regresión en 1,898.53 s y clasificación en 442.87 s, sin pérdida de ejecutores. El pico de memoria fue de ~3.5 GiB, más de los 3.42 GiB que tenía la VM antes de R12 (ver `resultados/memoria_resumen.csv`).

## R14. En streaming, cada acción dentro de foreachBatch volvía a leer el micro-lote
- **Fecha:** 2026-11-18
- **Qué pasó:** en la UI de Structured Streaming, cada micro-lote mostraba ~4 veces más filas de entrada que las enviadas (por ejemplo, 828 filas leídas para un lote de 207).
- **Cómo se notó:** en la captura de "Streaming Query Statistics" y en `numInputRows` de `recentProgress` (`resultados/diagnostico/streaming_progreso_sin_persist.csv`).
- **Causa:** dentro de `foreachBatch` se hacen 4 acciones (`count`, escribir predicciones, `min` de la hora de llegada y `distinct` de lotes), y cada una volvía a leer el archivo JSON de la carpeta de entrada.
- **Qué se hizo:** `df.persist()` al inicio de `foreachBatch` y `unpersist()` al final. Ahora `numInputRows` coincide con las filas enviadas (183, 207, 204, …).
- **Tiempo antes/después:** el procesamiento por micro-lote quedó igual (mediana 0.810 s antes y 0.811 s después) y la latencia pasó de 2.501 s a 2.337 s (mediana). Con lotes de ~200 filas, releer el archivo cuesta poco. La ganancia real es que cada micro-lote se lee una vez en lugar de 4, lo cual importaría con lotes grandes o con una fuente como Kafka.

## R15. Con 200,000 filas, el segundo worker no acelera la carga de trabajo
- **Fecha:** 2026-11-18
- **Qué pasó:** en la prueba de escalabilidad (100 % de los datos, mediana de 3), B (1 worker, 2 núcleos) tardó 50.78 s, C (2 workers, 1+1 núcleos) 60.76 s y D (2 workers, 2+2 núcleos) 62.07 s, contra 63.83 s de A (1 núcleo). Además, la repetición 1 de D tardó 122.55 s, con 101.34 s de entrenamiento, contra ~35-38 s en las otras dos. En esa corrida la memoria llegó al 83 % de la VM (3.59 GiB de 4.31), sin pérdida de ejecutores ni errores.
- **Cómo se notó:** en `resultados/escalabilidad/corridas.csv`. Con las métricas por etapa de las corridas C3, D2 y D3 (`resultados/metricas_spark/esc_*.csv`) se vio que la carga tiene 227 etapas, de las cuales ~185 duran menos de 0.2 s (mediana ~0.09 s). El GBT hace 20 iteraciones con varios trabajos pequeños cada una. D lanza el doble de tareas que C (863 contra 441) y suma más tiempo de ejecutores (~108-112 s contra 71 s) sin bajar el tiempo total. El GC fue bajo (2.8-5.3 s).
- **Interpretación:** con datos de ~7 MB por tabla, el tiempo de coordinar cada etapa (repartir tareas, enviarlas y recoger resultados) pesa más que el cálculo, y esa parte no se reparte entre núcleos (ley de Amdahl). Un segundo worker en la misma computadora agrega comunicación por red entre contenedores sin dar más capacidad real. La corrida lenta de D no se pudo explicar con las métricas, porque se guardaron solo desde C3; se reporta como valor atípico y por eso se usa la mediana.
- **Qué se hizo:** la serie de volumen se corre con B (la mejor configuración) y además D con 5x, para revisar si con más datos los núcleos adicionales sí ayudan.
- **Resultado con más volumen:** con 5x (1,000,000 filas, prueba de carga), D tardó 150.25 s contra 234.87 s de B (mediana de 3): **con más datos, el segundo worker sí ayudó (1.56 veces más rápido)**. El entrenamiento pasó de 195.88 s en B a 102.90 s en D. Según las métricas por etapa, el GC fue solo ~7 % del tiempo de los ejecutores en las dos configuraciones, así que no fue la memoria: con 1 millón de filas el trabajo es sobre todo cálculo (379 s de ejecutores en B contra 384-411 s en D, repartidos entre 2 y 4 núcleos), y por eso los núcleos adicionales sí se aprovechan. La memoria llegó al 83 % de la VM en D con 5x (3.61 GiB), sin pérdida de ejecutores.
