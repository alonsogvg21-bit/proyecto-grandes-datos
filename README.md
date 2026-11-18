# Predicción de tiempos de respuesta de servicios de emergencia

Proyecto final de **Grandes Datos** (grupo XA, Instituto Tecnológico de Zacatepec). Tercer avance:
desarrollo técnico, implementación y validación del pipeline.

- **Equipo:** dos estudiantes de Ing. Sistemas Computacionales (grupo XA).
- **Datos:** *Emergency Dispatch & Traffic Physics Dataset* (Razan Ihab, Kaggle, CC BY 4.0): 200,000 filas y
  29 columnas, **sintético**. El archivo es `synthetic_traffic_benchmark_200k.csv`.
- **Entorno de procesamiento:** Spark 3.5.9 Standalone + HDFS 3.3.6 en Docker Desktop. Es el clúster de las
  prácticas 7 y 8, más un archivo de sobrescritura del proyecto. Windows solo se usa para gráficas, Streamlit,
  el reporte y las capturas.

## Estructura

```
data/raw/                CSV original (no se sube a Git)
docker/                  Dockerfile (Spark + numpy) y docker-compose.proyecto.yml (sobrescritura)
docs/                    primer y segundo avance, notas de las prácticas 7 y 8
src/                     pipeline de Spark (se ejecuta dentro del clúster)
  utils_tiempo.py        medición de tiempos, SparkSession, rutas de HDFS, guardado de resultados
  features.py            variables derivadas y Pipeline de codificación (compartido)
  00_entorno.py          registra el entorno (se ejecuta en Windows)
  01_ingesta.py          CSV -> Bronce (esquema explícito, simulación JSON+CSV, diccionario, CSV vs Parquet)
  02_plata.py            limpieza -> Plata particionada por Area_Type (+ prueba con nulos inyectados)
  03_oro.py              variables derivadas, revisión de fuga, división 80/20, Pipeline de codificación
  04_sql.py              7 consultas Spark SQL + optimizaciones (poda, cache, broadcast, shuffle)
  05_modelos.py          LR/RF/GBT con y sin Expected, clasificador, CrossValidator, sesgo, importancia
  06_streaming.py        SIMULACIÓN de streaming con Structured Streaming (carpeta en HDFS)
  07_escalabilidad.py    carga de trabajo para la prueba de escalabilidad
  08_servicio.py         capa de servicio: predicciones precalculadas para el dashboard
scripts/
  ejecutar.sh            lanza una etapa con spark-submit desde spark-master y mide memoria (docker stats)
  escalabilidad.sh       orquesta la prueba de escalabilidad (configuraciones A-D y volúmenes)
  capturar.py            capturas de las interfaces web y de la salida real de los comandos
  resumen_memoria.py     resume resultados/memoria_docker.csv
  figuras.py             gráficas del reporte (figuras/)
  reporte.py             genera reporte/Tercer_avance_del_proyecto_final.docx
dashboard/app.py         dashboard de Streamlit
resultados/              métricas, tiempos, bitácora (bitacora_retos.md), logs, diagnósticos
figuras/                 gráficas PNG y capturas (figuras/capturas/)
reporte/                 reporte del tercer avance (.docx; no se sube al repositorio público)
```

Datos en HDFS: `/bigdata/proyecto/{raw,bronce,plata,oro,streaming,modelos,escalabilidad}` (dueño `spark`).

## Requisitos

- Windows 10/11 con Docker Desktop (backend WSL2) y Git Bash.
- `C:\Users\<usuario>\.wslconfig` con `memory=4608MB` y `swap=2GB` (ver bitácora R12). Después de crearlo,
  ejecutar `wsl --shutdown` y volver a abrir Docker Desktop.
- El clúster de las prácticas 7 y 8: `C:\bigdata\hdfs-cluster` y `C:\bigdata\spark-cluster`.
- Python 3.11 en Windows para el venv (solo gráficas, dashboard, reporte y capturas).

## Paso a paso

```bash
# 0) Entorno de Windows (una sola vez)
cd /c/proyectos/proyecto-grandes-datos
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt
.venv/Scripts/python -m playwright install chromium

# 1) Imagen de Spark con numpy y clúster con la sobrescritura del proyecto
docker build -t proyecto-spark:3.5.9-numpy docker/
cd /c/bigdata/hdfs-cluster && docker compose up -d
export MSYS_NO_PATHCONV=1
docker compose -f C:/bigdata/spark-cluster/docker-compose.yml \
               -f C:/proyectos/proyecto-grandes-datos/docker/docker-compose.proyecto.yml up -d
cd /c/proyectos/proyecto-grandes-datos

# 2) Data lake en HDFS y CSV de entrada
docker cp data/raw/synthetic_traffic_benchmark_200k.csv hadoop-namenode:/tmp/traffic.csv
docker exec hadoop-namenode bash -c "hdfs dfs -mkdir -p /bigdata/proyecto/raw && \
  hdfs dfs -put -f /tmp/traffic.csv /bigdata/proyecto/raw/synthetic_traffic_benchmark_200k.csv && \
  hdfs dfs -chown -R spark:supergroup /bigdata/proyecto"

# 3) Pipeline (cada etapa deja sus resultados en resultados/ y su log en resultados/logs/)
.venv/Scripts/python src/00_entorno.py
bash scripts/ejecutar.sh src/01_ingesta.py
bash scripts/ejecutar.sh src/02_plata.py
bash scripts/ejecutar.sh src/03_oro.py
bash scripts/ejecutar.sh src/04_sql.py
bash scripts/ejecutar.sh src/05_modelos.py          # ~40 min
bash scripts/ejecutar.sh src/06_streaming.py
bash scripts/ejecutar.sh src/07_escalabilidad.py preparar
bash scripts/escalabilidad.sh nucleos               # A, B, C, D (levanta/detiene spark-worker-2)
bash scripts/escalabilidad.sh volumen D             # 25 %, 50 %, 2x, 5x
bash scripts/ejecutar.sh src/08_servicio.py

# 4) Resultados para el reporte
.venv/Scripts/python scripts/resumen_memoria.py
.venv/Scripts/python scripts/figuras.py
.venv/Scripts/streamlit run dashboard/app.py         # http://localhost:8501
.venv/Scripts/python scripts/reporte.py
```

Para volver al clúster exactamente como en las prácticas, se levanta sin el segundo `-f`:
`cd C:\bigdata\spark-cluster && docker compose up -d` (nunca `down -v`).

## Notas

- Semilla fija `seed=42` en muestreos, divisiones y modelos.
- `ejecutar.sh` lanza `spark-submit` desde `spark-master` (el driver vive ahí, a diferencia de las prácticas),
  con `--driver-memory 768m --executor-memory 768m` (512m en la prueba de escalabilidad).
- Las simulaciones están marcadas como tales: integración JSON+CSV (etapa 1), streaming con archivos en lugar
  de Kafka (etapa 6) y volúmenes 2x/5x con datos replicados (etapa 7).
- Los retos reales y cómo se resolvieron están en `resultados/bitacora_retos.md`.

## Datos personales

Los reportes (.docx/.pdf), los avances anteriores en PDF y `scripts/datos_portada.json` (nombres de la
portada) no se suben al repositorio porque contienen datos personales. Para generar el reporte con portada,
crea `scripts/datos_portada.json` con `{"integrantes": ["Nombre Apellidos NúmeroDeControl", "..."]}`.
