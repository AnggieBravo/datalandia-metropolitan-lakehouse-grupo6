#!/usr/bin/env bash
# Descarga las 4 fuentes publicas citadas en el taller hacia data/raw.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAW="${LUMINA_DATA:-$SCRIPT_DIR/../../data}/raw"; mkdir -p "$RAW"; cd "$RAW"
CF=https://d37ci6vzurychx.cloudfront.net

echo "[1/4] NYC TLC Trip Record Data (enero 2024)"
curl -sSL -C - -o yellow_2024-01.parquet "$CF/trip-data/yellow_tripdata_2024-01.parquet"
curl -sSL -C - -o fhvhv_2024-01.parquet  "$CF/trip-data/fhvhv_tripdata_2024-01.parquet"
curl -sSL -o taxi_zone_lookup.csv "$CF/misc/taxi_zone_lookup.csv"
curl -sSL -o taxi_zones.zip "$CF/misc/taxi_zones.zip"

echo "[2/4] Uber Movement - SF Caltrain (Kaggle)"
curl -sSL -o kaggle.zip "https://www.kaggle.com/api/v1/datasets/download/vaishalij/san-francisco-caltrain-uber-movement-data"
unzip -o -q kaggle.zip && rm kaggle.zip

echo "[3/4] Array of Things (Chicago) - metadatos + primeros 40 MB del archivo historico"
GH=https://raw.githubusercontent.com/waggle-sensor/beehive-server/master/publishing-tools/projects/AoT_Chicago.complete
curl -sSL -o aot_nodes.csv "$GH/nodes.csv"
curl -sSL -o aot_sensors.csv "$GH/sensors.csv"
# El archivo completo pesa 33,7 GB; se toma solo el inicio (lecturas del 1 al 10 de enero de 2018).
# "head -c" corta la descarga en 40 MB exactos aunque el servidor ignore el rango pedido.
(curl -sSL -r 0-41943039 "https://www.mcs.anl.gov/research/projects/waggle/downloads/datasets/AoT_Chicago.complete.latest.tar" || true) | head -c 41943040 > aot_head.tar || true
python3 "$SCRIPT_DIR/extract_aot_sample.py" aot_head.tar aot_data_sample.csv && rm aot_head.tar

echo "[4/4] INE Chile - Censo 2024"
INE=https://censo2024.ine.gob.cl/wp-content/uploads/2025/03
curl -sSL -A "Mozilla/5.0" -o ine_D1.xlsx "$INE/D1_Poblacion-censada-por-sexo-y-edad-en-grupos-quinquenales.xlsx"
curl -sSL -A "Mozilla/5.0" -o ine_D2.xlsx "$INE/D2_Indice-de-envejecimiento-por-sexo.xlsx"
ls -lh
