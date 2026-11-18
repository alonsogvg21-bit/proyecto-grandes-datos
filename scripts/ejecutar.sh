#!/usr/bin/env bash
# Lanza una etapa del pipeline con spark-submit DESDE spark-master (ahí vive el driver),
# registra la memoria de los contenedores con docker stats cada 2 s y guarda el log.
#
# Uso (Git Bash en Windows):  bash scripts/ejecutar.sh src/01_ingesta.py [args...]
# Variables opcionales:
#   DRIVER_MEM (768m), EXEC_MEM (768m), CORES_MAX (2), ETIQUETA (nombre del script)
#   HDFS_POR_IP (1): el cliente HDFS usa la IP interna del DataNode en lugar de
#                    host.docker.internal (ver bitácora R10). 0 = como en las prácticas.
#   PAUSA_UI (0): segundos que la aplicación queda abierta al final (para capturar la UI 4041)
#   EXTRA_CONF: opciones extra para spark-submit
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

SCRIPT="$1"; shift || true
DRIVER_MEM="${DRIVER_MEM:-768m}"
EXEC_MEM="${EXEC_MEM:-768m}"
CORES_MAX="${CORES_MAX:-2}"
ETIQUETA="${ETIQUETA:-$(basename "$SCRIPT" .py)}"
HDFS_POR_IP="${HDFS_POR_IP:-1}"
PAUSA_UI="${PAUSA_UI:-0}"
MEM_CSV="resultados/memoria_docker.csv"
LOG="resultados/logs/${ETIQUETA}.log"
mkdir -p resultados/logs
[ -f "$MEM_CSV" ] || echo "fecha,etiqueta,contenedor,mem_usada,mem_limite,cpu_pct" > "$MEM_CSV"

CONF_HDFS=""
[ "$HDFS_POR_IP" = "1" ] && CONF_HDFS="--conf spark.hadoop.dfs.client.use.datanode.hostname=false"

# Muestreo de memoria en segundo plano
(
  while true; do
    ts=$(date +%Y-%m-%dT%H:%M:%S)
    docker stats --no-stream --format '{{.Name}},{{.MemUsage}},{{.CPUPerc}}' 2>/dev/null \
      | grep -E 'spark|hadoop' | sed 's# / #,#' | sed "s#^#${ts},${ETIQUETA},#" >> "$MEM_CSV"
    sleep 2
  done
) &
MUESTREO=$!
trap 'kill $MUESTREO 2>/dev/null || true' EXIT

{
  echo "# $(date '+%Y-%m-%d %H:%M:%S') | $SCRIPT $* | driver=$DRIVER_MEM executor=$EXEC_MEM cores.max=$CORES_MAX hdfs_por_ip=$HDFS_POR_IP"
  docker exec -e PYTHONUNBUFFERED=1 -e PYTHONPATH=/opt/proyecto/src -e PAUSA_UI="$PAUSA_UI" -e LOG_NIVEL="${LOG_NIVEL:-ERROR}" -e HDFS_URL="${HDFS_URL:-hdfs://namenode:8020}" spark-master \
    /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --driver-memory "$DRIVER_MEM" \
    --executor-memory "$EXEC_MEM" \
    --conf spark.cores.max="$CORES_MAX" \
    $CONF_HDFS \
    --py-files /opt/proyecto/src/utils_tiempo.py,/opt/proyecto/src/features.py \
    ${EXTRA_CONF:-} \
    "/opt/proyecto/$SCRIPT" "$@" 2>&1 | tee "scratch/full_${ETIQUETA}.log"
} | grep --line-buffered -vE " INFO |^\s+at |WARN NativeCodeLoader|Using Spark's default log4j" | tee "$LOG" || true
# El código de salida de docker exec no es confiable cuando el sistema mata al driver (bitácora R12):
# se revisa la marca que imprime utils_tiempo.cerrar() al terminar bien.
if ! grep -q "^\[fin\] ok" "$LOG"; then
  echo "ERROR: la aplicación no terminó bien (falta la marca [fin] ok). Revisar $LOG y docker inspect (OOMKilled)." | tee -a "$LOG"
  docker inspect spark-master spark-worker --format '{{.Name}} OOMKilled={{.State.OOMKilled}}' | tee -a "$LOG"
  exit 1
fi
