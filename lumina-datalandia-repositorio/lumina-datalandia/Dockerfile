# Imagen de la API de exposicion (Cloud Run). Plantilla NO construida en un proyecto real.
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi uvicorn duckdb websockets
COPY src ./src
COPY dashboard ./dashboard
ENV PYTHONPATH=/app
CMD ["uvicorn", "src.api.main:app", "--host", "0.0.0.0", "--port", "8080"]
