"""Etapa 0: registra el entorno en resultados/entorno.json.

Se ejecuta en Windows con el venv (no usa Spark): consulta al equipo anfitrión y,
con `docker exec`, a los contenedores del clúster Spark 3.5.9 Standalone + HDFS.
    .venv\\Scripts\\python src\\00_entorno.py
"""
import json
import os
import platform
import subprocess
import sys
from datetime import datetime
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
os.environ["MSYS_NO_PATHCONV"] = "1"


def run(cmd, timeout=120):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout,
                           encoding="utf-8", errors="replace")
        return (r.stdout + r.stderr).strip()
    except Exception as e:  # noqa: BLE001
        return f"no disponible ({e})"


def ps(cmd):
    return run(["powershell", "-NoProfile", "-Command", cmd])


def dx(contenedor, cmd):
    return run(["docker", "exec", contenedor, "bash", "-c", cmd])


def linea(texto, contiene):
    return next((l.strip() for l in texto.splitlines() if contiene in l), "")


master_json = json.loads(run(["curl", "-s", "http://localhost:8090/json/"]) or "{}")
spark_ver = dx("spark-master", "/opt/spark/bin/spark-submit --version 2>&1")

entorno = {
    "fecha_registro": datetime.now().isoformat(timespec="seconds"),
    "anfitrion": {
        "sistema_operativo": ps("(Get-CimInstance Win32_OperatingSystem).Caption") + " " + platform.version(),
        "procesador": ps("(Get-CimInstance Win32_Processor).Name"),
        "nucleos_fisicos": int(ps("(Get-CimInstance Win32_Processor).NumberOfCores")),
        "nucleos_logicos": os.cpu_count(),
        "ram_instalada_gb": float(ps("(Get-CimInstance Win32_PhysicalMemory | Measure-Object Capacity -Sum).Sum/1GB")),
        "ram_utilizable_gb": round(float(ps("(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory")) / 2**30, 2),
        "ram_texto_reporte": "8 GB instalados (7.19 GB utilizables)",
        "python_venv_windows": sys.version.split()[0],
        "uso_venv_windows": "Solo gráficas, Streamlit, python-docx y Playwright (no ejecuta Spark).",
        "ruta_proyecto": str(RAIZ),
    },
    "docker": {
        "version": run(["docker", "--version"]),
        "vm_memoria_gib": round(int(run(["docker", "info", "--format", "{{.MemTotal}}"])) / 2**30, 2),
        "vm_cpus": int(run(["docker", "info", "--format", "{{.NCPU}}"])),
        "backend": "WSL2 con .wslconfig memory=4608MB, swap=2GB (antes: valor por defecto, 3.42 GiB; bitácora R12)",
    },
    "procesamiento": {
        "modo": "Spark Standalone en Docker (spark-master + spark-worker) + HDFS (hadoop-namenode + hadoop-datanode)",
        "imagen_spark": "proyecto-spark:3.5.9-numpy (FROM apache/spark:3.5.9-python3 + numpy 1.26.4)",
        "imagen_hadoop": "apache/hadoop:3.3.6",
        "spark_version": linea(spark_ver, "version 3").split("version")[-1].strip(),
        "scala_java_contenedor": linea(spark_ver, "Using Scala"),
        "python_contenedor": dx("spark-master", "python3 --version"),
        "numpy_contenedor": dx("spark-worker", "python3 -c 'import numpy;print(numpy.__version__)'"),
        "so_contenedor": dx("spark-master", "grep PRETTY /etc/os-release | cut -d= -f2 | tr -d '\"'"),
        "master_url": master_json.get("url"),
        "workers": [{"id": w["id"], "host": w["host"], "nucleos": w["cores"], "memoria_mb": w["memory"],
                     "estado": w["state"]} for w in master_json.get("workers", []) if w.get("state") == "ALIVE"],
        "hdfs_url": "hdfs://namenode:8020 (las prácticas usan hdfs://host.docker.internal:8020)",
        "redes_docker": "spark-master y spark-worker en spark-net + hdfs-cluster_default (bitácora R10)",
        "cliente_hdfs": "dfs.client.use.datanode.hostname=false (IP interna del DataNode)",
        "lago_datos": "/bigdata/proyecto/{raw,bronce,plata,oro,streaming} (dueño spark)",
        "hdfs_replicacion": 1,
        "driver": "spark-submit se lanza desde spark-master (modo cliente): el driver vive en spark-master",
        "spark_submit": {"driver_memory": "768m", "executor_memory": "768m", "spark.cores.max": 2,
                         "spark.sql.shuffle.partitions": 4, "spark.sql.adaptive.enabled": True},
        "puertos": {"master_web": 8090, "worker_web": 8081, "app_ui_driver": 4041, "namenode_rpc": 8020,
                    "namenode_web": 9870, "datanode": 9866},
    },
    "cambios_vs_segundo_avance": {
        "procesamiento": "Plan: Spark en modo local dentro de un contenedor Jupyter. Real: clúster Spark 3.5.9 Standalone (Docker) de las prácticas 7 y 8, con el data lake en HDFS.",
        "java": "Plan: OpenJDK 17. Real: OpenJDK 11.0.31, el que trae la imagen oficial apache/spark:3.5.9.",
        "ram": "Plan: mínimo 8 GB. Real: 8 GB instalados (7.19 GB utilizables); la VM de Docker tiene 3.42 GiB.",
        "driver": "Prácticas 7 y 8: driver en spark-worker. Proyecto: driver en spark-master, para no competir por memoria con el ejecutor.",
    },
}
(RAIZ / "resultados" / "entorno.json").write_text(json.dumps(entorno, indent=2, ensure_ascii=False), encoding="utf-8")
print(json.dumps(entorno, indent=2, ensure_ascii=False))
