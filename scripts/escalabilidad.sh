#!/usr/bin/env bash
# Orquesta la prueba de escalabilidad (etapa 7). Cada corrida es una aplicación nueva (spark-submit).
#   bash scripts/escalabilidad.sh nucleos              # fases 1 y 2: configuraciones A, B, C, D con 100 %
#   bash scripts/escalabilidad.sh volumen <CONFIG>     # fase 3: v025, v050, v2x, v5x con la mejor config
# Configuraciones (ejecutores de 512m en todas):
#   A: 1 worker,  spark.cores.max=1
#   B: 1 worker,  spark.cores.max=2 (1 ejecutor de 2 núcleos)
#   C: 2 workers, spark.cores.max=2, spark.executor.cores=1 (1 ejecutor de 1 núcleo en cada worker)
#   D: 2 workers, spark.cores.max=4, spark.executor.cores=2 (1 ejecutor de 2 núcleos en cada worker)
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
COMPOSE=(docker compose -f C:/bigdata/spark-cluster/docker-compose.yml -f C:/proyectos/proyecto-grandes-datos/docker/docker-compose.proyecto.yml --profile dos-workers)
REPS=3

workers_vivos() {
  docker exec spark-master curl -s http://localhost:8080/json/ | python -c "import sys,json;print(json.load(sys.stdin)['aliveworkers'])"
}
esperar_workers() {  # $1 = número esperado
  for i in $(seq 1 60); do [ "$(workers_vivos)" = "$1" ] && return 0; sleep 3; done
  echo "ERROR: el Master no llegó a $1 workers vivos"; exit 1
}
dos_workers() { "${COMPOSE[@]}" up -d spark-worker-2 >/dev/null 2>&1; esperar_workers 2; echo "[esc] 2 workers vivos"; }
un_worker()   { "${COMPOSE[@]}" stop spark-worker-2 >/dev/null 2>&1; esperar_workers 1; echo "[esc] 1 worker vivo"; }

correr() {  # config volumen rep [--poda]
  local cfg=$1 vol=$2 rep=$3 extra=${4:-}
  local cores conf workers
  case $cfg in
    A) cores=1; conf="";                                  workers=1 ;;
    B) cores=2; conf="--conf spark.executor.cores=2";     workers=1 ;;
    C) cores=2; conf="--conf spark.executor.cores=1";     workers=2 ;;
    D) cores=4; conf="--conf spark.executor.cores=2";     workers=2 ;;
  esac
  echo "[esc] $(date +%H:%M:%S) config=$cfg volumen=$vol rep=$rep"
  ETIQUETA="esc_${cfg}_${vol}_r${rep}" EXEC_MEM=512m CORES_MAX=$cores EXTRA_CONF="$conf" \
    bash scripts/ejecutar.sh src/07_escalabilidad.py correr --config "$cfg" --workers "$workers" \
    --volumen "$vol" --rep "$rep" $extra 2>&1 | grep -E "CORRIDA|ERROR|Traceback" | cut -c1-260
}

case "${1:-}" in
  nucleos)
    un_worker
    for r in $(seq 1 $REPS); do correr A v100 "$r"; correr B v100 "$r"; done
    dos_workers
    for r in $(seq 1 $REPS); do correr C v100 "$r"; correr D v100 "$r"; done
    ;;
  volumen)
    cfg=${2:?falta la configuración}
    [ "$cfg" = "A" ] || [ "$cfg" = "B" ] && un_worker || dos_workers
    for r in $(seq 1 $REPS); do
      correr "$cfg" v025 "$r"; correr "$cfg" v050 "$r"; correr "$cfg" v2x "$r" --poda; correr "$cfg" v5x "$r" --poda
    done
    ;;
  punto)   # una configuración en un solo volumen, 3 repeticiones:  punto D v5x
    cfg=${2:?falta la configuración}; vol=${3:?falta el volumen}
    [ "$cfg" = "A" ] || [ "$cfg" = "B" ] && un_worker || dos_workers
    for r in $(seq 1 $REPS); do correr "$cfg" "$vol" "$r" --poda; done
    ;;
  *) echo "uso: $0 nucleos | volumen <CONFIG> | punto <CONFIG> <VOLUMEN>"; exit 1 ;;
esac
echo "[esc] terminado $(date +%H:%M:%S)"
