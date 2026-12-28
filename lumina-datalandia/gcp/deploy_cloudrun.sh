#!/usr/bin/env bash
# Sube la API + el tablero de Lumina a Cloud Run como servicio privado.
#
# Necesita: un proyecto de Google Cloud con una cuenta de facturación asociada.
# La prueba gratuita de $300 sirve; Cloud Run ademas tiene 2 millones de requests gratis al mes,
# No se garantiza costo cero: también intervienen CPU, memoria, compilación y almacenamiento.
#
#   bash gcp/deploy_cloudrun.sh MI_ID_DE_PROYECTO
set -euo pipefail
cd "$(dirname "$0")/.."

PROYECTO="${1:?Falta el ID del proyecto. Uso: bash gcp/deploy_cloudrun.sh MI_ID_DE_PROYECTO}"
REGION="${REGION:-us-central1}"
CLAVE="${LUMINA_API_KEY:-demo-lumina}"

echo "[1/3] Activando servicios en el proyecto $PROYECTO"
gcloud config set project "$PROYECTO"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com

echo "[2/3] Construyendo la imagen y desplegando (tarda entre 3 y 6 minutos)"
gcloud run deploy lumina-api \
  --source . \
  --region "$REGION" \
  --no-allow-unauthenticated \
  --memory 512Mi --cpu 1 --min-instances 0 --max-instances 1 \
  --set-env-vars "LUMINA_API_KEY=$CLAVE,LUMINA_API_KEY_PUBLICA=demo-publica"

echo "[3/3] Listo. Abre la URL que aparece arriba (termina en .run.app)"
echo "      Servicio privado. Para abrirlo: gcloud run services proxy lumina-api --region $REGION --port 8080"
echo "      En otra terminal: curl -H 'X-API-Key: demo-lumina' http://localhost:8080/v1/condados"
