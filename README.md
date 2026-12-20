# DataLandia Metropolitan — Lumina Smart Mobility Data Lakehouse (Grupo 6)

Back-end de datos para **Lumina**, la autoridad de tránsito unificada de **DataLandia Metropolitan** (caso *Transporte y Movilidad Urbana — Smart Mobility*).
Proyecto final del curso **Taller de Arquitectura Big Data** (UTEC, Sección 1).

Propuesta: un **Lakehouse open source** (Kafka + Flink + Spark + Apache Iceberg) corriendo sobre **GCP**, que sirve las cuatro verticales del caso: decisiones en tiempo real, planes diarios, informes operativos (OLAP) y mantenimiento predictivo.

**Estado actual: Entrega 1** (Examen + Proyecto Parte 1).

## Equipo

| Integrante | Usuario de GitHub |
| --- | --- |
| _(completar)_ | |
| _(completar)_ | |
| _(completar)_ | |

## Arquitectura por capas

| Capa | Tecnología | Notas |
| --- | --- | --- |
| Fuentes | GPS y apps, sensores IoT y OART, mapas y eventos, históricos y censo | Streaming y batch |
| Ingesta | Gateway MQTT (VerneMQ), Apache Kafka, Debezium, Airflow + Spark | Tópicos por dominio, esquemas Avro |
| Cómputo | Apache Flink (tiempo real), Apache Spark (batch y ML), dbt, Great Expectations | Procesamiento híbrido |
| Almacenamiento | Apache Iceberg en Cloud Storage (bronce, plata, oro), Valkey, PostGIS, Trino + BigQuery | Lakehouse como fuente de verdad |
| Exposición | FastAPI (REST), WebSockets, Superset y Grafana | OpenAPI, OAuth 2.0 |
| Transversal | IAM y cifrado, catálogo y enmascaramiento, Prometheus, OpenTofu sobre GKE | |

## Entrega 1: dónde está cada requisito

| Parte | Requisito de la rúbrica | Documento |
| --- | --- | --- |
| Examen | Justificación del stack tecnológico | [05-stack-y-escalabilidad](docs/entrega1/05-stack-y-escalabilidad.md) |
| Examen | Escalabilidad y performance en picos de demanda | [05-stack-y-escalabilidad](docs/entrega1/05-stack-y-escalabilidad.md) |
| Examen | Justificación económica y optimización de costos | [06-costos](docs/entrega1/06-costos.md) |
| Examen | Plan de recuperación y alta disponibilidad (DRP/HA) | [07-drp-ha](docs/entrega1/07-drp-ha.md) |
| P1 | Integración multifuente (streaming y batch) | [02-fuentes-e-integracion](docs/entrega1/02-fuentes-e-integracion.md) |
| P1 | Diagrama de arquitectura end-to-end | [03-arquitectura-end-to-end](docs/entrega1/03-arquitectura-end-to-end.md) |
| P1 | Definición de ingesta y storage | [04-ingesta-y-storage](docs/entrega1/04-ingesta-y-storage.md) |

Contexto y supuestos: [01-contexto-y-supuestos](docs/entrega1/01-contexto-y-supuestos.md). Procesamiento, modelado y gobierno (diseño): [08](docs/entrega1/08-procesamiento-modelado-gobierno.md). Regiones, interoperabilidad y conclusiones: [09](docs/entrega1/09-regiones-interoperabilidad-conclusiones.md).

La correspondencia entre el PDF del caso y los documentos está en [`docs/trazabilidad.md`](docs/trazabilidad.md).

## Estructura del repositorio

```
.
├── README.md
├── docs/
│   ├── entrega1/          # Informe de la Entrega 1 (Examen + P1)
│   └── trazabilidad.md    # Requisitos del caso -> documento donde se cubren
└── .gitignore
```

## Hoja de ruta

| Entrega | Fecha | Contenido | Estado |
| --- | --- | --- | --- |
| 1 | 19-dic (ampliada al 20-dic, 7 pm) | Examen + P1: blueprint, ingesta y storage | **Entregada en este repo** |
| 2 | 22-dic, 11:59 pm | P2: pipelines streaming y batch, modelo en estrella, gobierno de datos | Se agregará en `pipelines/` y `docs/entrega2/` |
| 3 | 29-dic, 5 pm | P3: API, demo end-to-end, repositorio, slides y calculadora de consumo | Se agregará en `api/`, `infra/` y `docs/entrega3/` |

## Supuestos de dimensionamiento

Los volúmenes son supuestos propios, no datos del caso: 1.000.000 de viajes al día, 10.000 mensajes por segundo en promedio y 60.000 en un desfile, 300 bytes por mensaje. Detalle en [`01-contexto-y-supuestos`](docs/entrega1/01-contexto-y-supuestos.md).

## Datasets de referencia

NYC TLC Trip Record Data, Uber Movement (San Francisco), Array of Things y el censo del INE de Chile, tal como sugiere el enunciado del caso. Se usan como fuentes de referencia y se asignan a una tabla de zonas de DataLandia para poder cruzarlos.
