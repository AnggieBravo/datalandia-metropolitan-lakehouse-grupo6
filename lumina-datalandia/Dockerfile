# Imagen de la API de exposicion (Cloud Run).
# Lleva dentro los resultados ya procesados (gold + tabla de servicio + extracto de la hora punta),
# así la nube no necesita bajar los 30 millones de viajes ni ejecutar Spark.
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi uvicorn duckdb websockets
COPY src ./src
COPY dashboard ./dashboard
COPY data/gold ./data/gold
COPY data/serving ./data/serving
COPY data/prep ./data/prep
ENV PYTHONPATH=/app
CMD ["uvicorn", "src.api.main:app", "--host", "0.0.0.0", "--port", "8080"]
