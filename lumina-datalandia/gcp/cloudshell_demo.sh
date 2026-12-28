#!/usr/bin/env bash
# Demo dentro de Cloud Shell (la terminal de Google en el navegador).
# Es gratis y no pide tarjeta. Usa los resultados ya procesados que vienen en el repositorio,
# así que no baja los 30 millones de viajes ni necesita una máquina grande.
#
#   bash gcp/cloudshell_demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

echo "[1/3] Instalando lo necesario (2-3 minutos)"
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -q fastapi uvicorn duckdb websockets pyspark==3.5.3 setuptools pyarrow

echo "[2/3] Procesando las solicitudes en vivo (hasta 180 segundos)"
export SPARK_DRIVER_MEMORY=1g
export SPARK_MASTER="local[2]"
command -v java >/dev/null || { echo "Falta Java; no se ejecutó streaming."; exit 1; }
export PYTHONPATH="$(pwd)"
export PYSPARK_PYTHON=python3
rm -rf data/landing data/checkpoints \
       data/silver/solicitudes_stream data/quarantine/solicitudes_stream
python3 src/streaming/stream_realtime.py --duracion 180 &
STREAM_PID=$!
trap 'kill "$STREAM_PID" 2>/dev/null || true' EXIT
echo "En otra terminal: source .venv/bin/activate; python3 -m uvicorn src.api.main:app --host 0.0.0.0 --port 8080"
sleep 14
kill -0 "$STREAM_PID" || { echo "Falló el streaming. Revisar errores arriba."; exit 1; }
python3 src/streaming/producer_replay.py
wait "$STREAM_PID"
trap - EXIT

echo "Streaming terminado. La API continúa en la otra terminal."
