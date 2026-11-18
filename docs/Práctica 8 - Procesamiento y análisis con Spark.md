---
title: "Práctica 8 — Procesamiento y análisis de datos con Spark"
materia: Grandes Datos
fecha: 2026-11-11
tags: [bigdata, spark, pyspark, hdfs, sparksql, practica8]
---

# Práctica 8 — Procesamiento y análisis de datos con Spark

> [!abstract] Resumen
> Seis experimentos y una actividad integradora sobre el entorno de la práctica 7: **HDFS** (NameNode + DataNode) y **Spark 3.5.9** (Master + Worker) en Docker. Spark leyó `socialnet.csv` (1 000 000 registros) desde HDFS, aplicó transformaciones y acciones, hizo consultas con Spark SQL, guardó resultados en HDFS y se analizaron sus particiones y tareas.
>
> Producto del PDF: [[Practica8_Spark_Analisis.ipynb]], el Notebook con el código funcional y las respuestas (25 celdas ejecutadas sin errores).

## Arquitectura y flujo de la práctica

```mermaid
flowchart LR
    A["socialnet.csv<br/>HDFS /bigdata/socialnet<br/>1 bloque · 86.3 MB"] -->|"Spark lee<br/>hdfs://host.docker.internal:8020"| B["DataFrame<br/>1 000 000 filas · 7 columnas"]
    B --> C["Exp. C<br/>select · filter · count · groupBy"]
    B --> D["Exp. D<br/>vista temporal + SQL"]
    B --> F["Exp. F<br/>2 → 4 particiones<br/>4 tareas, 2 a la vez"]
    C --> E["Exp. E / Actividad 8<br/>write.csv(mode overwrite)"]
    D --> E
    E --> R["HDFS /bigdata/resultados<br/>eventos_por_tipo<br/>actividad_integral"]
```

### Cambios respecto al PDF

| PDF | En esta práctica | Motivo |
|---|---|---|
| Hadoop en `C:\bigdata\hadoop-docker` | `C:\bigdata\hdfs-cluster` | Desde la práctica 7 el HDFS activo está ahí. `hadoop-docker` es de la práctica 5 y usa los mismos nombres de contenedor, así que levantarlo chocaría |
| Spark Master en `localhost:8080` | `localhost:8090` | El 8080 lo ocupa Apache de XAMPP (sigue igual que en la práctica 7) |
| Cambiar `analisis_socialnet.py` y `analisis_sql.py` | Se cambiaron por el código de esta práctica | La versión de la práctica 7 se guardó en `aplicaciones\practica7\` |
| `experimento_particiones.py` | Igual al PDF, más una pausa opcional `PAUSA_UI` (0 s por defecto) | Para revisar Stages, Tasks y Executors en `http://localhost:4040` |

> [!warning] Copiar los comandos en una sola línea
> En el PDF los `spark-submit` están partidos (`spark://spark-` / `master:7077`). Al pegarlos así falla con `NullPointerException`. Todos los comandos de este reporte ya están en una sola línea.

---

## 1. Preparación del entorno de trabajo

### 1.1 Iniciar Hadoop
```powershell
docker compose ls                       # proyectos activos: hdfs-cluster y spark-cluster
Set-Location C:\bigdata\hdfs-cluster
docker compose up -d
docker ps
```
`docker compose ls` muestra que el Hadoop activo es `hdfs-cluster`, y que el proyecto `hadoop-docker` (práctica 5) no tiene contenedores.
![[capturas/01-1-iniciar-hadoop.png]]

### 1.2 Verificar el almacenamiento HDFS
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/socialnet
docker exec -it hadoop-namenode hdfs dfs -du -h /bigdata/socialnet/socialnet.csv
```
![[capturas/01-2-verificar-hdfs.png]]

### 1.3 Iniciar Spark
```powershell
Set-Location C:\bigdata\spark-cluster
docker compose up -d
docker compose ps
start http://localhost:8090      # Spark Master
start http://localhost:8081      # Spark Worker
start http://localhost:9870      # Hadoop NameNode
```
![[capturas/01-3-iniciar-spark.png]]
![[capturas/01-3-web-master.png]]
![[capturas/01-3-web-worker.png]]
![[capturas/01-3-web-namenode.png]]

### 1.4 Comunicación entre Spark y Hadoop
```powershell
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/prueba_spark.py
docker exec -it spark-worker python3 -c "import socket; [socket.create_connection(('host.docker.internal',p),5).close() for p in (8020,9866)]; print('NameNode 8020 y DataNode 9866 accesibles desde Spark')"
```
La prueba terminó bien, y desde Spark se llega tanto al NameNode (8020) como al DataNode (9866), que es de donde se descargan los bloques.
![[capturas/01-4-prueba-spark.png]]

## 2. Experimento A — Verificación de Apache Spark

### Procedimiento 1–3: Master, Worker y recursos
```powershell
start http://localhost:8090
(Invoke-WebRequest http://localhost:8080).Content      # el 8080 devuelve XAMPP, no Spark
```
![[capturas/02-0-puerto-8080.png]]

| Dato | Valor |
|---|---|
| Master | `spark://spark-master:7077`, estado ALIVE |
| Workers registrados | 1: `worker-20261111202137-spark-worker-7078`, ALIVE |
| Recursos | 2 núcleos y 2.0 GiB de memoria |

![[capturas/02-1-master-antes.png]]

### Procedimiento 4–5: ejecutar la prueba y revisar Completed Applications
```powershell
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/prueba_spark.py
start http://localhost:8090
```
![[capturas/02-4-prueba-spark.png]]
![[capturas/02-5-master-completed.png]]

### Preguntas del experimento A
| Pregunta | Respuesta |
|---|---|
| a) ¿Qué función desempeña el Spark Master? | Coordina el clúster: registra a los Workers, conoce sus núcleos y memoria y asigna recursos (ejecutores) a cada aplicación. No procesa datos |
| b) ¿Cuál es la responsabilidad del Worker? | Poner sus recursos a disposición (aquí 2 núcleos y 2 GB) y lanzar los ejecutores que hacen las tareas |
| c) ¿Qué muestra la interfaz web del Master? | Su URL y estado (ALIVE), los Workers con estado, núcleos y memoria, los recursos en uso, y las aplicaciones en ejecución y terminadas con estado y duración |
| d) ¿Diferencia entre spark-submit y solo código Python? | El código solo describe qué hacer. `spark-submit` lo envía al clúster: crea el Driver, pide recursos al Master y reparte las tareas. Con Python normal no se usa el clúster |
| e) ¿Por qué verificar que el Worker esté registrado? | Sin Workers no hay núcleos ni memoria: la aplicación se quedaría en espera (WAITING) y nunca terminaría |

## 3. Experimento B — Lectura de datos de HDFS con Spark

### 3.1 Verificar el archivo en HDFS
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/socialnet
docker exec -it hadoop-namenode hdfs fsck /bigdata/socialnet/socialnet.csv -files -blocks -locations
```
`fsck` muestra que el archivo es **1 bloque** con 1 réplica en el DataNode, y que el estado es **HEALTHY**.
![[capturas/03-1-archivo-hdfs.png]]

### 3.2–3.3 Ejecutar la lectura e identificar la estructura
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\leer_hdfs.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/leer_hdfs.py
```
![[capturas/03-2-leer-hdfs-py.png]]
![[capturas/03-3-ejecutar-leer-hdfs.png]]

Resultado: 7 columnas (6 de tipo `string` y `timestamp` de tipo fecha y hora), los 10 primeros registros y un total de **1 000 000**.

### Preguntas del experimento B
| Pregunta | Respuesta |
|---|---|
| a) ¿Qué significa que un archivo esté en HDFS? | Está en el sistema de archivos distribuido: dividido en bloques (hasta 128 MB) guardados en DataNodes, con un NameNode que sabe dónde está cada uno. `socialnet.csv` (86.3 MB) ocupa 1 bloque |
| b) ¿Qué hace el NameNode cuando Spark pide leer? | Responde con los metadatos: qué bloques forman el archivo y en qué DataNode está cada uno. No envía los datos |
| c) ¿Qué hace el DataNode durante la lectura? | Entrega los bytes del bloque. Spark se conecta a él por el puerto 9866 |
| d) ¿Diferencia entre show() y count()? | `show(10)` muestra las primeras filas y solo lee lo necesario. `count()` recorre todo el archivo y devuelve un número: 1 000 000 |
| e) ¿Ventajas de un DataFrame para CSV? | Columnas con nombre y tipo, filtros y agrupaciones con funciones o SQL sin separar líneas a mano, y Spark optimiza y reparte el trabajo solo |

## 4. Experimento C — Transformaciones y acciones

### 4.1–4.7 Programa `analisis_socialnet.py`
Antes de cambiar el programa se respaldaron todas las aplicaciones de la práctica 7:
```powershell
New-Item -ItemType Directory -Force -Path C:\bigdata\spark-cluster\aplicaciones\practica7
Get-ChildItem C:\bigdata\spark-cluster\aplicaciones -File | Copy-Item -Destination C:\bigdata\spark-cluster\aplicaciones\practica7\
notepad C:\bigdata\spark-cluster\aplicaciones\analisis_socialnet.py
```
![[capturas/04-1-analisis-socialnet-py.png]]

### 4.8 Ejecutar el programa
```powershell
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/analisis_socialnet.py
```
![[capturas/04-8-ejecutar-analisis.png]]

| Operación | Tipo | Resultado |
|---|---|---|
| `df.select("event_type")` | Transformación | Solo la columna `event_type` |
| `df.filter(col("event_type") == "like")` | Transformación | Solo las filas de tipo `like` |
| `show()` | Acción | Muestra 10 filas |
| `likes.count()` | Acción | **199 688** eventos `like` |
| `groupBy("event_type").agg(count("*"))` | Transformación | Total por tipo, que se muestra con `show()` |

Evento más frecuente: **view (200 326)**, seguido de share 200 220, comment 200 104, like 199 688 y follow 199 662.

### Preguntas del experimento C
| Pregunta | Respuesta |
|---|---|
| a) ¿Qué es una transformación? | Una operación que crea un DataFrame nuevo (`select`, `filter`, `groupBy`). Es **perezosa**: solo se anota en un plan, sin leer datos |
| b) ¿Qué es una acción y cuándo ejecuta? | Una operación que pide un resultado (`show`, `count`, `collect`, escribir). En ese momento Spark ejecuta todas las transformaciones pendientes |
| c) ¿Diferencia entre select() y filter()? | `select()` elige **columnas**; `filter()` elige **filas** que cumplen una condición |
| d) ¿Para qué se usa groupBy()? | Para juntar las filas con el mismo valor y calcular algo por grupo, como el total de eventos por tipo |
| e) ¿Qué información da contar eventos por tipo? | Qué interacciones usan más los usuarios. `view` es la más común, pero solo 664 eventos por encima de `follow`: la actividad está equilibrada |

## 5. Experimento D — Consultas analíticas con Spark SQL

### 5.1–5.6 Programa `analisis_sql.py`
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\analisis_sql.py      # la version de la practica 7 quedo en aplicaciones\practica7
```
![[capturas/05-1-analisis-sql-py.png]]

### 5.7 Ejecutar el programa
```powershell
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/analisis_sql.py
```
![[capturas/05-7-ejecutar-sql.png]]

**Comparación con el experimento C:** los totales por tipo son idénticos. Solo cambia la forma de escribir la operación: funciones de DataFrame en C y una consulta SQL en D. `SELECT DISTINCT` devolvió los 5 tipos: comment, follow, like, share y view.

### Preguntas del experimento D
| Pregunta | Respuesta |
|---|---|
| a) ¿Qué es Spark SQL? | El módulo para consultar DataFrames con SQL. Spark convierte la consulta en el mismo tipo de plan que usa con DataFrames y la ejecuta en el clúster |
| b) ¿Para qué sirve una vista temporal? | Da un nombre de tabla (`eventos`) al DataFrame para usarlo en SQL. Dura lo que la sesión y no copia los datos |
| c) ¿Qué hace GROUP BY? | Agrupa las filas con el mismo valor para aplicar funciones como `COUNT(*)` a cada grupo |
| d) ¿Diferencia entre DISTINCT y GROUP BY? | `DISTINCT` solo devuelve los valores distintos. `GROUP BY` también agrupa, pero permite calcular por grupo (el total de cada tipo) |
| e) ¿Ventajas de SQL con grandes datos? | Lenguaje conocido, consultas cortas y legibles, y Spark las optimiza y reparte entre núcleos o equipos sin cambiar la consulta |

## 6. Experimento E — Guardar resultados de Spark en HDFS

### 6.1 Permisos de escritura
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata
docker exec -it hadoop-namenode hdfs dfs -mkdir -p /bigdata/resultados
docker exec -it hadoop-namenode hdfs dfs -chown spark:supergroup /bigdata/resultados
docker exec -it hadoop-namenode hdfs dfs -chmod 775 /bigdata/resultados
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata
```
La carpeta ya era de `spark` desde la práctica 7. Con `chmod 775` pasó de `drwxr-xr-x` a `drwxrwxr-x`.
![[capturas/06-1-permisos.png]]

### 6.2 Programa `guardar_resultados.py`
Es el mismo de la práctica 7 y ya tiene las rutas y el bloque que pide el PDF.
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\guardar_resultados.py
```
![[capturas/06-2-guardar-resultados-py.png]]

### 6.3 Ejecutar la aplicación
```powershell
Set-Location C:\bigdata\spark-cluster
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/guardar_resultados.py
```
![[capturas/06-3-ejecutar-guardar.png]]

### 6.4–6.5 Verificar y consultar
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/resultados/eventos_por_tipo
docker exec -it hadoop-namenode bash -c "hdfs dfs -cat /bigdata/resultados/eventos_por_tipo/part-*"
start http://localhost:9870/explorer.html#/bigdata/resultados/eventos_por_tipo
```
![[capturas/06-4-verificar-archivos.png]]
![[capturas/06-5-web-resultados.png]]

### Preguntas del experimento E
| Pregunta | Respuesta |
|---|---|
| a) ¿Por qué almacenar y no solo mostrar? | Lo de la pantalla se pierde al cerrar la consola. En HDFS se puede consultar, compartir o reutilizar sin volver a procesar el millón de registros |
| b) ¿Qué hace write.csv()? | Escribe el DataFrame como archivos CSV en la ruta indicada; con `header` incluye los nombres de columna |
| c) ¿Qué significa mode("overwrite")? | Si la carpeta de salida ya existe, se reemplaza. Sin esto, la segunda ejecución fallaría |
| d) ¿Por qué un directorio y no un solo CSV? | Cada partición la escribe una tarea en paralelo, y cada una crea su archivo `part-…`. Aquí hay un solo `part-` porque el resultado tiene 5 filas |
| e) ¿Qué hace el archivo _SUCCESS? | Es un archivo vacío que Spark crea solo si todas las tareas terminaron bien: indica que la salida está completa |
| f) ¿Por qué configurar permisos en /bigdata/resultados? | Spark escribe como el usuario `spark` y `/bigdata` es de `hadoop` con permisos `755`. En la práctica 7, sin esto, apareció `Permission denied` |

## 7. Experimento F — Particiones y ejecución de tareas

### 7.1–7.2 Programa `experimento_particiones.py`
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\experimento_particiones.py
```
![[capturas/07-2-particiones-py.png]]

### 7.3 Ejecutar el experimento
```powershell
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/experimento_particiones.py
```
![[capturas/07-3-ejecutar-particiones.png]]

### 7.4 Interpretación
| Dato | Valor |
|---|---|
| Particiones iniciales | **2** |
| Registros | 1 000 000 |
| Particiones después de `repartition(4)` | **4** |
| Registros por partición | 249 999 · 250 001 · 250 000 · 250 000 |

### 7.5 Interfaz web: Stages, Tasks y Executors
La interfaz con el detalle de una aplicación (4040) solo existe mientras la aplicación corre. Por eso se ejecutó con una pausa de 60 segundos:
```powershell
docker exec -it -e PAUSA_UI=60 spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/experimento_particiones.py
# mientras sigue abierta:
start http://localhost:4040/jobs/
start http://localhost:4040/stages/
start http://localhost:4040/executors/
start http://localhost:8090
```
![[capturas/07-5-master-app-running.png]]
![[capturas/07-5-app-jobs.png]]
![[capturas/07-5-app-stages.png]]

La etapa 7 (`collect`, después de `repartition(4)`) tiene **4 tareas, una por partición**, todas en el ejecutor 0. Dos empezaron a las 14:40:26 y las otras dos a las 14:40:32: el ejecutor tiene **2 núcleos**, así que procesa 2 tareas a la vez.
![[capturas/07-5-app-stage-4-tareas.png]]
![[capturas/07-5-app-executors.png]]
![[capturas/07-5-master-final.png]]

### Preguntas del experimento F
| Pregunta | Respuesta |
|---|---|
| a) ¿Qué es una partición? | Un pedazo de los datos que Spark procesa como una unidad; cada partición la procesa una tarea |
| b) ¿Por qué dividir en particiones? | Para trabajar en paralelo (un núcleo por partición), repartir datos entre equipos y reintentar solo la parte que falle |
| c) ¿Qué hace getNumPartitions()? | Dice en cuántas particiones está el DataFrame: 2 al leer y 4 después de `repartition(4)` |
| d) ¿repartition() vs. distribución original? | La original la decide Spark al leer (tamaño del archivo, bloques, núcleos). `repartition(n)` crea `n` particiones parejas, pero cuesta un *shuffle*: aquí movió 66.4 MiB entre tareas |
| e) ¿Relación entre particiones y tareas? | En cada etapa hay una tarea por partición: 4 particiones → 4 tareas; 2 particiones → 2 tareas |
| f) ¿Por qué 4 particiones no son 4 trabajadores? | Las particiones son datos y los Workers son máquinas. Aquí hay 1 Worker con 2 núcleos: las 4 tareas corrieron en el mismo ejecutor, de dos en dos |
| g) ¿Cómo elegir el número de particiones? | Tamaño de los datos (≈100–200 MB por partición), núcleos (2–3 particiones por núcleo), memoria del ejecutor y costo del *shuffle*. Pocas dejan núcleos ociosos; demasiadas agregan coordinación |

## 8. Actividad integradora

### 8.1–8.2 Contenedores activos y archivo disponible
```powershell
docker ps
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/socialnet
```
![[capturas/08-1-contenedores-y-archivo.png]]

### 8.3–8.9 Aplicación `actividad_integral.py`
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\actividad_integral.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/actividad_integral.py
```
![[capturas/08-3-actividad-integral-py.png]]
![[capturas/08-3-ejecutar-actividad.png]]

### 8.10–8.11 Archivos generados y contenido
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/resultados/actividad_integral
docker exec -it hadoop-namenode bash -c "hdfs dfs -cat /bigdata/resultados/actividad_integral/part-*"
docker exec -it hadoop-namenode hdfs dfs -ls -R /bigdata/resultados
start http://localhost:9870/explorer.html#/bigdata/resultados/actividad_integral
```
![[capturas/08-10-verificar-salida.png]]
![[capturas/08-12-web-actividad.png]]

### 8.12 Explicación de los resultados
| Paso | Resultado |
|---|---|
| 8.3 Lectura | Directo de HDFS: `hdfs://host.docker.internal:8020/bigdata/socialnet/socialnet.csv` |
| 8.4 Columnas y tipos | `event_id`, `user_id`, `content_id`, `event_type`, `device`, `country`: string · `timestamp`: timestamp |
| 8.5 Total de registros | 1 000 000 |
| 8.6 Agrupación por `event_type` | view 200 326 · share 200 220 · comment 200 104 · like 199 688 · follow 199 662 |
| 8.7 Evento más frecuente | **view**, con 200 326 eventos |
| 8.8 Consulta equivalente en SQL | Mismo resultado: «El resultado con DataFrame y con SQL es igual: True» |
| 8.9–8.11 Almacenamiento | `/bigdata/resultados/actividad_integral` con `part-…csv` (las 5 filas) y `_SUCCESS` |

## 9. Preguntas generales de reflexión
| Pregunta | Respuesta |
|---|---|
| a) Diferencia principal entre HDFS y Spark | HDFS **guarda** (NameNode y DataNodes); Spark **procesa** (Master, Worker, Driver y Executor). `socialnet.csv` vive en HDFS y Spark lo leyó para contarlo, filtrarlo y agruparlo |
| b) ¿Por qué son complementarios? | HDFS da almacenamiento grande y tolerante a fallas; Spark da procesamiento rápido en memoria. Ninguno tiene que hacer el trabajo del otro |
| c) Ventajas de guardar en HDFS y procesar con Spark | Los datos no se copian al equipo del analista: Spark los lee en paralelo por particiones y guarda ahí mismo los resultados, aunque sean más grandes que la memoria de una computadora |
| d) DataFrames vs. Spark SQL | Funciones encadenadas en Python frente a una consulta SQL. Mismo resultado y mismo plan (8.8 dio `True`). DataFrames se integra mejor con el código; SQL es más fácil de leer para quien sabe bases de datos |
| e) ¿Qué pasa con una transformación sin acción? | Nada se ejecuta (evaluación perezosa). `likes = df.filter(...)` no lee datos; el trabajo empieza con `likes.count()`, que dio 199 688 |
| f) ¿Por qué considerar las particiones? | Definen cuántas tareas hay y cuánto paralelismo se aprovecha. Pocas dejan núcleos sin usar; muchas agregan coordinación; una muy grande puede no caber en memoria |
| g) ¿Problemas si Spark no puede escribir en HDFS? | Falla con `Permission denied` y no se guarda nada; el cálculo se pierde (pasó en la práctica 7 hasta dar `/bigdata/resultados` al usuario `spark`) |
| h) ¿Qué pasa si el DataNode no está disponible? | El NameNode sabe dónde está el bloque pero nadie lo entrega. Con 1 réplica la lectura falla y `fsck` marca CORRUPT, como en la práctica 6 con la computadora B apagada. Con replicación 2–3 se leería otra copia |
| i) Ventajas de guardar los resultados en HDFS | Quedan junto a los datos, protegidos por la replicación, disponibles para otras aplicaciones y como entrada de análisis posteriores |
| j) ¿Qué revisar antes de procesar varios GB? | Espacio en HDFS y replicación (`dfsadmin -report`); núcleos y memoria de Workers y ejecutores; número de particiones; permisos de salida; conexión con NameNode y DataNodes; y la RAM del equipo (aquí Docker tiene ~3.5 GB y la computadora quedó al límite) |

## 10. Al terminar la práctica
Primero se detiene Spark y después Hadoop, **sin `-v`**, para no borrar los volúmenes con los datos de HDFS:
```powershell
Set-Location C:\bigdata\spark-cluster
docker compose down
Set-Location C:\bigdata\hdfs-cluster        # el PDF dice C:\bigdata\hadoop-docker
docker compose down
docker ps
docker volume ls
```
![[capturas/10-detener-servicios.png]]

Para comprobarlo, se volvieron a levantar los servicios (`docker compose up -d` en `hdfs-cluster` y en `spark-cluster`): `socialnet.csv` y los dos resultados seguían en HDFS, con estado **HEALTHY**.

> [!note] Incidencia durante la práctica: memoria
> Al ejecutar el Notebook, la RAM libre de Windows llegó a 0 GB (la computadora tiene 7.2 GB y Docker usa ~3.5 GB). En una ejecución, el ejecutor dejó de responder 60 segundos (`Lost executor 0 … Not receiving heartbeat`), aunque el resultado fue correcto. Se reinició la máquina virtual de Docker (`wsl --shutdown`), se volvieron a levantar los servicios y la celda se repitió sin errores. Con más datos convendría cerrar otros programas o dar más memoria a Docker.

## Conclusiones
- HDFS almacena y Spark procesa: los seis experimentos leyeron `socialnet.csv` de HDFS y dos de ellos guardaron ahí sus resultados.
- Las transformaciones solo planean y las acciones ejecutan; DataFrames y Spark SQL llegan al mismo resultado.
- Las particiones definen las tareas: 4 particiones generaron 4 tareas, pero el paralelismo real lo limitan los 2 núcleos del Worker.
