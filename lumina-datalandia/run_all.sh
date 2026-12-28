#!/usr/bin/env bash
# Corre la demo completa de extremo a extremo en local.
set -euo pipefail
cd "$(dirname "$0")"; source run_env.sh
[ -f data/raw/yellow_2024-01.parquet ] || bash src/ingest/00_download_sources.sh
python3 src/ingest/01_bronze_ingest.py
python3 src/batch/02_silver_transform.py
python3 src/batch/03_gold_modelo_estrella.py
python3 src/batch/04_gold_marts.py
python3 src/batch/05_plan_diario_ml.py
# streaming: el job escucha 95 s mientras el productor reproduce 30 minutos de solicitudes reales
rm -rf data/landing data/checkpoints data/serving data/silver/solicitudes_stream data/quarantine/solicitudes_stream
python3 src/streaming/stream_realtime.py --duracion 95 & sleep 14
python3 src/streaming/producer_replay.py; wait
python3 src/governance/data_quality.py
python3 -m pytest -q tests
echo "Listo. API + tablero:  python3 -m uvicorn src.api.main:app --port 8080   ->  http://localhost:8080"
