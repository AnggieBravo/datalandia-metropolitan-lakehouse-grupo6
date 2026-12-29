# Lumina · Plataforma de datos para DataLandia (Smart Mobility)

Back-End inteligente de la RFP de Lumina: ingesta, procesamiento batch y streaming, modelo analítico,
gobierno de datos y API de exposición. Todo el stack es de código abierto (Spark, Beam, Airflow, Parquet)
y se despliega sobre servicios administrados de GCP.

## Qué hay en este repositorio

| Carpeta | Contenido | Estado |
|---|---|---|
| `src/ingest` | Descarga de las 4 fuentes públicas e ingesta a BRONZE | Ejecutado |
| `src/batch` | PySpark: SILVER (limpieza + cruces), GOLD (modelo estrella + marts), plan diario con Spark ML | Ejecutado |
| `src/streaming` | Productor de solicitudes en vivo + Spark Structured Streaming | Ejecutado |
| `src/governance` | 11 controles de calidad, catálogo de dominios y roles | Ejecutado |
| `src/api` + `dashboard` | API REST + WebSocket (FastAPI) y tablero | Ejecutado |
| `tests` | 7 pruebas de reglas de negocio | Ejecutado |
| `data/gold` · `data/serving` · `data/prep` | **Resultados ya procesados**: marts del dimensiones y marts (sin fact_viaje), tabla de servicio y extracto de la hora punta | Incluidos en el repositorio |
| `gcp/` | Terraform, Dataflow (Beam), Composer (Airflow), BigQuery y los scripts de despliegue | Plantillas y scripts; sin comprobar en una cuenta GCP |
| `docs/` | Calculadora de consumo y Excel con los datos de origen + guía de réplica | Documento |

## Desplegar en Google Cloud

Dos rutas: Cloud Shell es gratuito; Cloud Run requiere facturación. No se garantiza costo cero en una cuenta de pago.

```bash
# A) Cloud Shell — gratis y sin tarjeta. Corre dentro de la terminal de Google en el navegador.
bash gcp/cloudshell_demo.sh

# B) Cloud Run — despliega la API y el tablero como servicio privado.
#    Necesita la prueba gratuita de $300 de Google Cloud (no cobra durante la prueba).
bash gcp/deploy_cloudrun.sh MI_ID_DE_PROYECTO
```

Ambas usan los resultados que ya vienen en `data/gold`, `data/serving` y `data/prep`,
El batch no se repite. Cloud Shell reproduce la hora punta; Cloud Run muestra una copia estática de resultados. No hay conexión de streaming entre ambos servicios.

## Fuentes de datos (todas reales y públicas)

| Fuente | Qué aporta | Hace el papel de |
|---|---|---|
| NYC TLC Trip Record Data (enero 2024: yellow + high-volume FHV) | 22,6 M viajes con horas, zonas, distancia, tarifa, espera | Viajes y solicitudes de Lumina |
| Uber Movement – SF Caltrain (Kaggle) | 2.084 tiempos de viaje origen-destino | Tiempos de referencia de tráfico |
| Array of Things (Chicago) | 7,36 M lecturas de 13 nodos (1–10 ene 2018) | Sensores de estaciones OART |
| INE Chile – Censo 2024 | Población por comuna y tramo de edad | Demografía de los 8 condados |

El Excel `docs/Lumina_Datos_de_Origen_y_Replicacion.xlsx` trae esos datos ya extraídos, con el enlace
exacto de cada fuente, su huella SHA-256 y los resultados que deben salir al repetir el proceso.

Como son ciudades distintas, el cruce usa una tabla de equivalencias declarada en `src/common/config.py`
(zona → condado, nodo → condado, destino → condado, provincia → condado). Es una simulación explícita.

## Correrlo completo desde cero (batch + streaming + calidad + pruebas)

Requisitos: Python 3.10+, Java 17, ~3 GB de disco y ~1 GB de datos crudos.

```bash
pip install -r requirements.txt
./run_all.sh                                      # descarga, batch, streaming, calidad y pruebas (≈ 8 min)
python3 -m uvicorn src.api.main:app --port 8080   # API + tablero en http://localhost:8080  (docs en /docs)
```

Claves de demo: `X-API-Key: demo-lumina` (operador) y `demo-publica` (público).

## Resultados de la última corrida

- 21.735.928 viajes válidos; 892.626 registros a cuarentena con su motivo.
- Espera promedio 3,14 min (p90 6,07); velocidad en hora punta 20–21 km/h (el caso indica 24).
- Tarifa de un viaje individual: 3,83 USD/km; costo de operar el vehículo: 2,43 USD/km; conducir un auto propio: 0,51 USD/km (AAA 2024).
- Streaming: 17.349 solicitudes reales en 30 ventanas de 1 minuto; prueba de pico de 99.260 eventos en 19 s.
- Plan diario: la línea base estacional (error 13,97 %) superó al modelo GBT (17,78 %) y fue la elegida.
- Calidad: 10 de 11 controles OK y 1 aviso (27 % de los viajes por app no informa tiempo de espera).

El paquete de demo no incluye fact_viaje ni SILVER completos. Para las siete pruebas originales, ejecuta primero el procesamiento mensual con `bash run_all.sh`.

## 👥 Equipo (Grupo 6)

- Anggie Bravo
- Heidi Guevara
