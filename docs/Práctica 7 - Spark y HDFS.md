---
title: "Práctica 7 — Instalación y configuración de Spark"
materia: Grandes Datos
fecha: 2026-11-04
tags: [bigdata, spark, pyspark, hdfs, docker, practica7]
---

# Práctica 7 — Instalación y configuración de Spark

> [!abstract] Resumen
> Clúster **Apache Spark 3.5.9** en modo Standalone (`spark-master` + `spark-worker`) conectado al **HDFS** de la práctica 6, todo en una sola computadora con Docker Desktop, como pide la sección 2 del PDF. Spark leyó `socialnet.csv` (1 000 000 registros) desde HDFS, hizo el análisis con DataFrames y con Spark SQL, y guardó los resultados de nuevo en HDFS.
>
> Entregable del PDF: [[Practica7_Spark_HDFS.ipynb]], el Notebook con el código funcional y las respuestas.

## Arquitectura

```mermaid
flowchart LR
    subgraph PC["Windows 11 + Docker Desktop"]
        subgraph H["Red hdfs-cluster"]
            NN["hadoop-namenode<br/>RPC 8020 · web 9870"]
            DN["hadoop-datanode<br/>datos 9866 · web 9864<br/>anuncia host.docker.internal"]
            NN --- DN
        end
        subgraph S["Red spark-net"]
            M["spark-master<br/>7077 · web 8090→8080"]
            W["spark-worker<br/>2 núcleos · 2 GB<br/>web 8081 · app 4040"]
            W -- "se registra" --> M
            subgraph W2["dentro del Worker"]
                D["Driver"] --> E["Executor"]
            end
        end
        W2 -- "hdfs://host.docker.internal:8020" --> NN
        E -- "lee y escribe bloques :9866" --> DN
    end
```

| Componente | Función |
|---|---|
| Spark Master | Registra los Workers y reparte los recursos |
| Spark Worker | Aporta núcleos y memoria al clúster |
| Driver | Coordina una aplicación y la divide en tareas |
| Executor | Ejecuta las tareas y guarda los datos intermedios |
| SparkSession | Punto de entrada a DataFrames y Spark SQL desde PySpark |

### Cambios respecto al PDF

| Cambio | Motivo |
|---|---|
| Web del Master en `8090:8080` | El puerto 8080 de Windows lo ocupa **Apache de XAMPP** |
| Puerto `4040` publicado en el Worker | Para ver jobs, etapas y ejecutores de cada aplicación (11.3) |
| `conf/spark-defaults.conf` con `dfs.client.use.datanode.hostname=true` | Spark se conecta al DataNode por el nombre que anuncia y no por su IP interna de Docker |
| `spark.hadoop.dfs.replication=1` en el mismo archivo | Sin esto, Spark escribe con 3 réplicas y con un solo DataNode quedan incompletas |
| DataNode local añadido a `C:\bigdata\hdfs-cluster` | La práctica pide NameNode y DataNode en la misma computadora |
| NameNode con `hdfs://namenode:8020` en lugar de la IP | La IP cambiaba en cada red; el respaldo de la práctica 6 quedó en `config\namenode.practica6-backup` |
| `/bigdata/resultados` con dueño `spark` | Spark escribe como el usuario `spark` y `/bigdata` pertenece a `hadoop` |
| `analisis_sql_consultas.py` y `monitor_tareas.py` | Las 5 consultas del 9.3 y la evidencia de tareas del 11.3 |

---

## 1. Requisitos previos

### 1.1 Verificar Docker
```powershell
docker --version
docker compose version
docker info
```
![[capturas/01-1-docker-version.png]]
![[capturas/01-1-docker-info.png]]

### 1.2 Verificar el entorno HDFS
Están `hadoop-namenode` y `hadoop-datanode`, con `Live datanodes (1)`.

Preparación de HDFS en esta computadora (DataNode local y NameNode sin IP fija):
```powershell
Set-Location C:\bigdata\hdfs-cluster
Copy-Item .\config\namenode .\config\namenode.practica6-backup -Recurse      # respaldo de la practica 6
Copy-Item .\docker-compose.yml .\docker-compose.practica6-backup.yml
notepad .\config\namenode\core-site.xml      # fs.defaultFS = hdfs://namenode:8020
notepad .\config\namenode\hdfs-site.xml      # dfs.namenode.rpc-address = namenode:8020
New-Item -ItemType Directory -Force -Path .\config\datanode
notepad .\config\datanode\core-site.xml      # fs.defaultFS = hdfs://namenode:8020
notepad .\config\datanode\hdfs-site.xml      # dfs.datanode.hostname = host.docker.internal
notepad .\docker-compose.yml                 # se agrega el servicio datanode (puertos 9864, 9866, 9867)
docker compose config --quiet
docker compose up -d --force-recreate
```

Verificación del entorno:
```powershell
docker ps
docker exec -it hadoop-namenode hdfs dfsadmin -report
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/socialnet
```
![[capturas/01-2-docker-ps.png]]
![[capturas/01-2-dfsadmin-report.png]]
![[capturas/01-2-ls-socialnet.png]]

> [!note] Recarga de `socialnet.csv`
> El archivo de la práctica 6 tenía su bloque en la computadora B, que no estaba conectada. HDFS entró en modo seguro. Se salió con `hdfs dfsadmin -safemode leave` y se volvió a cargar con `hdfs dfs -put -f`, como indica el PDF. Ahora el bloque está en el DataNode local y el estado es **HEALTHY**.

```powershell
docker exec -it hadoop-namenode hdfs dfsadmin -safemode get
docker exec -it hadoop-namenode hdfs dfsadmin -safemode leave
docker cp C:\bigdata\socialnet.csv hadoop-namenode:/tmp/socialnet.csv
docker exec -it hadoop-namenode hdfs dfs -mkdir -p /bigdata/socialnet
docker exec -it hadoop-namenode hdfs dfs -put -f /tmp/socialnet.csv /bigdata/socialnet/
# eventos.csv de la practica 6 tambien tenia su bloque en B: se recarga desde la copia local
docker cp C:\bigdata\hdfs-cluster\eventos.csv hadoop-namenode:/tmp/eventos.csv
docker exec -it hadoop-namenode hdfs dfs -put -f /tmp/eventos.csv /bigdata/practica/datos/
docker exec -it hadoop-namenode hdfs fsck /      # Status: HEALTHY, Missing blocks: 0
```

### 1.3 Verificar los puertos de HDFS
```powershell
Test-NetConnection localhost -Port 8020
Test-NetConnection localhost -Port 9870
docker port hadoop-datanode
start http://localhost:9870
```
![[capturas/01-3-puertos-hdfs.png]]
![[capturas/01-3-web-namenode.png]]
![[capturas/01-3-web-datanodes.png]]

## 2. Arquitectura en una computadora

### 2.1 Puertos — el 8080 estaba ocupado
Como pide el PDF, primero se identificó qué aplicación usaba el puerto: **Apache de XAMPP** (`httpd`). Dentro del contenedor el Master sí responde en 8080, así que se publicó en el **8090** de Windows.
```powershell
(Invoke-WebRequest http://localhost:8080).Content          # devuelve "Welcome to XAMPP"
Get-Process httpd                                          # proceso de Apache (XAMPP)
docker exec spark-master curl -s http://localhost:8080 | findstr "<title>"   # el Master responde dentro del contenedor
notepad C:\bigdata\spark-cluster\docker-compose.yml        # "8080:8080" -> "8090:8080"
Set-Location C:\bigdata\spark-cluster
docker compose up -d
(Invoke-WebRequest http://localhost:8090).Content          # ahora responde "Spark Master at spark://spark-master:7077"
```
![[capturas/02-1-puerto-8080-ocupado.png]]

| Servicio | Puerto | Uso |
|---|---|---|
| NameNode | 8020 | Comunicación HDFS |
| NameNode web | 9870 | Interfaz web de Hadoop |
| DataNode | 9866 | Transferencia de bloques |
| Spark Master | 7077 | Aplicaciones y Workers |
| Spark Master web | **8090** (PDF: 8080) | Interfaz web de Spark |
| Spark Worker web | 8081 | Interfaz web del Worker |
| Aplicación | 4040 | Jobs, etapas y tareas |

**2.2** Master y Worker son contenedores distintos en la **misma** computadora: sirve para estudiar la arquitectura, pero no protege contra fallas físicas.

## 3. Preparación del entorno Spark
```powershell
docker pull apache/spark:3.5.9-python3
docker images
New-Item -ItemType Directory -Force -Path C:\bigdata\spark-cluster
Set-Location C:\bigdata\spark-cluster
New-Item -ItemType Directory -Force -Path .\aplicaciones
New-Item -ItemType Directory -Force -Path .\datos
New-Item -ItemType Directory -Force -Path .\conf
```
![[capturas/03-1-docker-pull-spark.png]]
![[capturas/03-2-estructura.png]]

## 4. Docker Compose de Spark
```powershell
notepad C:\bigdata\spark-cluster\docker-compose.yml
notepad C:\bigdata\spark-cluster\conf\spark-defaults.conf
```
![[capturas/04-docker-compose-yml.png]]

### 4.2 Validar e iniciar
```powershell
Set-Location C:\bigdata\spark-cluster
docker compose config
docker compose up -d
docker compose ps
```
![[capturas/04-2-compose-config.png]]
![[capturas/04-2-compose-ps.png]]

### 4.3 Registros
```powershell
docker logs --tail 100 spark-master
docker logs --tail 100 spark-worker
```
![[capturas/04-3-logs-master.png]]
El Worker se volvió a registrar solo después de recrear el Master para cambiar el puerto:
![[capturas/04-3-logs-worker.png]]

### 4.4 Interfaces web
```powershell
start http://localhost:8090      # Spark Master (en el PDF: 8080)
start http://localhost:8081      # Spark Worker
```
![[capturas/04-4-web-master.png]]
![[capturas/04-4-web-worker.png]]

## 5. Verificar el funcionamiento de Spark
```powershell
docker exec -it spark-worker /opt/spark/bin/spark-submit --version
docker exec -it spark-worker python3 --version
```
![[capturas/05-1-spark-version.png]]
![[capturas/05-2-python-version.png]]

### 5.3 Conexión Master–Worker
| Dato | Valor |
|---|---|
| Nombre del Worker | `worker-20261104214451-spark-worker-7078` |
| Estado | ALIVE |
| Núcleos disponibles | 2 |
| Memoria disponible | 2.0 GiB |
| Aplicaciones activas | 0 |

### 5.4–5.6 Primera prueba
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\prueba_spark.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/prueba_spark.py
start http://localhost:8090
```
![[capturas/05-4-prueba-spark-py.png]]
![[capturas/05-5-ejecutar-prueba.png]]
![[capturas/05-6-web-master-app.png]]

## 6. Conexión entre Spark y HDFS
Spark está en otra red de Docker y llega a HDFS por `host.docker.internal`. No se usa `localhost`, que dentro del contenedor es el propio contenedor.
```powershell
docker exec -it spark-worker python3 -c "import socket; s=socket.create_connection(('host.docker.internal',8020),5); print('Conexion con NameNode correcta'); s.close()"
docker exec -it spark-worker python3 -c "import socket; s=socket.create_connection(('host.docker.internal',9866),5); print('Conexion con DataNode correcta'); s.close()"
```
![[capturas/06-2-conexion-namenode.png]]
![[capturas/06-3-conexion-datanode.png]]

### 6.4 Dirección anunciada por el DataNode
`fsck` muestra el bloque con la IP interna `172.19.0.3:9866`, pero el DataNode anuncia `Hostname: host.docker.internal`.
```powershell
docker exec -it hadoop-namenode hdfs fsck /bigdata/socialnet/socialnet.csv -files -blocks -locations
docker exec -it hadoop-namenode hdfs dfsadmin -report      # lineas Name: y Hostname:
```
![[capturas/06-4-fsck-ubicacion.png]]

En esta computadora la IP interna también era alcanzable desde Spark. Aun así se configuró la conexión por nombre, que funciona aunque el DataNode esté en otra red o en otro equipo (como la computadora B):
```powershell
docker exec -it spark-worker python3 -c "import socket; s=socket.create_connection(('172.19.0.3',9866),5); print('Conexion con la IP interna correcta'); s.close()"
Get-Content C:\bigdata\hdfs-cluster\config\datanode\hdfs-site.xml
Get-Content C:\bigdata\spark-cluster\conf\spark-defaults.conf
```
![[capturas/06-4-config-datanode.png]]

### 6.5 Ruta de los datos
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/socialnet
```
![[capturas/06-5-ruta-datos.png]]

## 7. Leer HDFS con PySpark
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\leer_hdfs.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/leer_hdfs.py
```
![[capturas/07-1-leer-hdfs-py.png]]
![[capturas/07-2-ejecutar-leer-hdfs.png]]

`printSchema()` muestra 7 columnas (`timestamp` se detectó como fecha), `show(10)` los 10 primeros registros y `count()` da **1 000 000**. Spark leyó el archivo directo de HDFS.

## 8. Analítica con PySpark
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\analisis_socialnet.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/analisis_socialnet.py
```
![[capturas/08-1-analisis-socialnet-py.png]]
![[capturas/08-2-ejecutar-analisis.png]]

### 8.3 Interpretación
| Pregunta | Respuesta |
|---|---|
| a) Evento más frecuente | `view`, 200 326 (los 5 tipos rondan el 20 %) |
| b) País con más actividad | Argentina (`AR`), 166 965 |
| c) Dispositivo con más eventos | `desktop`, 334 191 |
| d) Registros | 1 000 000 |
| e) Utilidad de los usuarios distintos | Medir personas reales y no acciones: unos 100 000 usuarios y unos 10 eventos por usuario, para conocer el alcance y los usuarios activos. `approx_count_distinct` estimó 100 413 y el conteo exacto da 99 990 (0.4 % de diferencia): es rápido con datos grandes, a cambio de un error pequeño |
| f) Información para una empresa | En qué países y dispositivos invertir, qué interacción predomina, cuántos usuarios activos tiene y quiénes participan más. Aquí los datos son sintéticos y están muy parejos |

## 9. Spark SQL
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\analisis_sql.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/analisis_sql.py
```
![[capturas/09-1-analisis-sql-py.png]]
![[capturas/09-2-ejecutar-sql.png]]

### 9.3 Consultas modificadas
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\analisis_sql_consultas.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/analisis_sql_consultas.py
```
![[capturas/09-3-consultas-py.png]]
![[capturas/09-3-ejecutar-consultas.png]]

| Consulta | Resultado |
|---|---|
| 1. Cinco países con mayor actividad | AR 166 965 · ES 166 926 · CL 166 815 · CO 166 759 · MX 166 449 |
| 2. Evento predominante por país | AR share · CL view · CO view · ES share · MX comment · US comment |
| 3. Dispositivos más usados | desktop 334 191 · mobile 333 060 · tablet 332 749 |
| 4. Usuarios con más eventos | U078701 (26) · U000059, U003687, U011990, U023490, U061716 (25) |
| 5. Distribución porcentual | view 20.03 % · share 20.02 % · comment 20.01 % · like 19.97 % · follow 19.97 % |

## 10. Guardar resultados en HDFS
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\guardar_resultados.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/guardar_resultados.py
```
![[capturas/10-1-guardar-resultados-py.png]]

> [!warning] Primer intento: error de permisos
> `Permission denied: user=spark, access=WRITE, inode="/bigdata":hadoop:supergroup:drwxr-xr-x`. Spark escribe como el usuario `spark` y `/bigdata` pertenece a `hadoop`.

![[capturas/10-2a-error-permisos.png]]

Solución: crear `/bigdata/resultados` con dueño `spark`. Es más seguro que abrir permisos 777 en `/bigdata`. Además se agregó `spark.hadoop.dfs.replication 1` a `spark-defaults.conf` para que los resultados se guarden con 1 réplica, y se volvió a ejecutar.
```powershell
docker exec -it hadoop-namenode hdfs dfs -mkdir -p /bigdata/resultados
docker exec -it hadoop-namenode hdfs dfs -chown spark:supergroup /bigdata/resultados
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata
notepad C:\bigdata\spark-cluster\conf\spark-defaults.conf     # spark.hadoop.dfs.replication 1
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/guardar_resultados.py
```
![[capturas/10-2b-corregir-permisos.png]]
![[capturas/10-2c-ejecutar-guardar.png]]

### 10.3 Verificación
Hay un archivo `part-…csv` con los datos y un `_SUCCESS` vacío que confirma que la escritura terminó; los dos con **1 réplica**.
```powershell
docker exec -it hadoop-namenode hdfs dfs -ls /bigdata/resultados/eventos_por_tipo
docker exec -it hadoop-namenode bash -c "hdfs dfs -cat /bigdata/resultados/eventos_por_tipo/part-*"
start http://localhost:9870/explorer.html#/bigdata/resultados/eventos_por_tipo
```
![[capturas/10-3-verificar-hdfs.png]]
![[capturas/10-3-web-explorer-resultados.png]]

## 11. Verificación del procesamiento

### 11.1 Interfaz del Master
```powershell
start http://localhost:8090      # Master: workers, recursos y aplicaciones
start http://localhost:8081      # Worker: ejecutores
```
Durante la ejecución: 2 núcleos y 1024 MiB en uso, aplicación en estado **RUNNING**.
![[capturas/11-1-master-app-en-ejecucion.png]]
Al final: Master **ALIVE**, 1 Worker, 9 aplicaciones **FINISHED**.
![[capturas/11-1-master-final.png]]

### 11.2 Interfaz del Worker
![[capturas/11-2-worker-app-en-ejecucion.png]]
![[capturas/11-2-worker-final.png]]
Los ejecutores terminados aparecen como `KILLED`. Es normal en Standalone: el Worker los cierra cuando termina la aplicación.

### 11.3 Distribución de tareas (`monitor_tareas.py`, interfaz 4040)
La interfaz 4040 solo existe mientras la aplicación corre, así que `monitor_tareas.py` hace el análisis y deja la aplicación abierta un rato. Para estas capturas se dejó abierta 120 s; en el Notebook bastan 30 s, porque los datos se leen por su API.
```powershell
notepad C:\bigdata\spark-cluster\aplicaciones\monitor_tareas.py
docker exec -it spark-worker /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/monitor_tareas.py
# mientras la aplicacion sigue abierta:
start http://localhost:4040/jobs/
start http://localhost:4040/stages/
start http://localhost:4040/executors/
```
![[capturas/11-3-monitor-tareas-salida.png]]
![[capturas/11-3-app-jobs.png]]
![[capturas/11-3-app-stages.png]]
![[capturas/11-3-app-executors.png]]
![[capturas/11-3-app-environment.png]]

| Dato | Valor observado |
|---|---|
| Jobs | 8, todos SUCCEEDED |
| Tareas ejecutadas | 12 (las lecturas del archivo se dividen en 2 tareas, una por núcleo) |
| Ejecutores | 1 ejecutor con 2 núcleos en `spark-worker`; el driver con 0 núcleos (solo coordina) |
| Recursos | 2 núcleos, 1 GiB por ejecutor, 345.5 MiB leídos |
| Duración | Etapas de 0.2 s a 12 s; la primera lectura (inferir el esquema) es la más lenta |
| Estado final | FINISHED |

### 11.4 Interpretación
- **Procesamiento paralelo — sí:** 2 tareas a la vez, una por núcleo del Worker.
- **Procesamiento distribuido entre computadoras — no:** Master, Worker, Driver y Executor están en la misma máquina.

Para distribuir entre equipos hay que añadir Workers en otras computadoras que se registren en `spark://<IP del Master>:7077`.

## Conclusiones
- HDFS **almacena** y Spark **procesa**: Spark leyó `socialnet.csv` de HDFS y guardó ahí sus resultados.
- Con DataFrames y con SQL se llega a los mismos números: 1 000 000 eventos repartidos casi por igual entre 5 tipos, 6 países y 3 dispositivos, y unos 100 000 usuarios distintos.
- En una sola computadora hay paralelismo, pero no distribución física.
