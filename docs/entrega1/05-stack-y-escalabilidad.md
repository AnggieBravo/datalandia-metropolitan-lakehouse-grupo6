# 5. Stack tecnológico y escalabilidad

El núcleo es open source y GCP aporta la infraestructura gestionada. Así se respeta el requisito de estándares abiertos del caso y se puede replicar la plataforma en otras regiones metropolitanas con infraestructura como código (OpenTofu).

## Qué aporta Google Cloud

La plataforma corre íntegramente sobre Google Cloud:

- **GKE** aloja Kafka, Flink, Valkey y las APIs.
- **Cloud Storage** guarda el Lakehouse (bronce, plata y oro).
- **Dataproc** ejecuta Spark en lotes, con VMs Spot para abaratar.
- **BigQuery** responde las consultas de los tableros.
- **Cloud Composer**, **Memorystore**, **Cloud Run**, **Datastream** y **Pub/Sub** son las versiones administradas de varias piezas, y se pueden usar en lugar de las open source.
- **Cloud KMS** e **IAM** protegen el acceso y el cifrado.

## Stack por capa

| Capa | Tecnología | Licencia | Dónde corre en GCP |
| --- | --- | --- | --- |
| Gateway IoT | VerneMQ (MQTT) | Apache 2.0 | GKE |
| Bus de eventos | Apache Kafka con Strimzi | Apache 2.0 | GKE |
| Captura de cambios | Debezium | Apache 2.0 | GKE (Kafka Connect) |
| Streaming | Apache Flink | Apache 2.0 | GKE con el operador de Flink |
| Batch y ML | Apache Spark, MLlib, MLflow | Apache 2.0 | Dataproc con VMs Spot |
| Orquestación | Apache Airflow | Apache 2.0 | GKE o Cloud Composer |
| Modelado y calidad | dbt Core, Great Expectations | Apache 2.0 | Tareas de Airflow |
| Lakehouse | Apache Iceberg | Apache 2.0 | Cloud Storage |
| Estado en vivo | Valkey | BSD-3 | GKE |
| Geoespacial | PostgreSQL con PostGIS | PostgreSQL / GPL-2.0 | Cloud SQL o GKE |
| OLAP | Trino y BigQuery | Apache 2.0 / propietario | GKE y BigQuery |
| Exposición | FastAPI, WebSockets, Superset | MIT / Apache 2.0 | GKE |
| Observabilidad e IaC | Prometheus, Grafana, OpenTofu | Apache 2.0 / AGPL / MPL 2.0 | GKE |

BigQuery es el único componente propietario. Es opcional: lee las mismas tablas Iceberg que Trino.

## Equivalentes administrados en GCP

Cada componente open source tiene un servicio administrado equivalente en GCP. El diseño se puede ejecutar con ellos si el equipo prefiere no operar la infraestructura; la base open source responde a la exigencia del caso y a la portabilidad entre regiones.

| Función | Open source del diseño | Equivalente administrado en GCP |
| --- | --- | --- |
| Bus de eventos | Apache Kafka | Pub/Sub o Managed Service for Apache Kafka |
| Entrada de sensores (MQTT) | VerneMQ | No hay un servicio MQTT administrado en GCP desde que se cerró IoT Core en 2023; se mantiene un broker en GKE conectado a Pub/Sub |
| Captura de cambios de pagos y flota | Debezium | Datastream |
| Streaming | Apache Flink | Dataflow (Apache Beam) |
| Batch y ML | Apache Spark | Dataproc o Dataproc Serverless |
| Lakehouse | Iceberg sobre Cloud Storage | Cloud Storage con tablas Iceberg de BigLake |
| OLAP | Trino | BigQuery |
| Estado en vivo | Valkey | Memorystore |
| Geoespacial | PostgreSQL con PostGIS | Cloud SQL para PostgreSQL con PostGIS |
| Orquestación | Apache Airflow | Cloud Composer |
| API de exposición | FastAPI | Cloud Run |
| Catálogo y gobierno | DataHub u OpenMetadata | Dataplex |
| Cifrado y llaves | Llaves propias | Cloud KMS |

**Kafka frente a Pub/Sub:** para el volumen supuesto, Pub/Sub costaría unos USD 1.130 al mes (USD 40 por TiB, un publicador y tres suscriptores). Un clúster Kafka de 48 vCPU cuesta entre USD 1.100 y 1.700 al mes. La diferencia es pequeña y compra portabilidad.

## Escalabilidad en un desfile (60.000 mensajes por segundo, 18 MB/s)

| Capa | Mecanismo de escala |
| --- | --- |
| Gateway MQTT | Pods adicionales según conexiones activas (HPA) |
| Kafka | Más particiones y brokers; 18 MB/s es una fracción de su capacidad |
| Flink | Paralelismo autoescalable, estado en RocksDB, checkpoints en Cloud Storage; de 64 a 192 vCPU |
| Valkey | Clúster con fragmentos por vehículo y réplicas de lectura |
| API y WebSockets | HPA por CPU y solicitudes, límites de tasa por cliente |
| Lakehouse | Cloud Storage escala solo; compactación nocturna en Iceberg |
| OLAP | BigQuery serverless, hasta 2.000 slots concurrentes por proyecto |

Prácticas: pre-escalado programado 2 horas antes de eventos conocidos, contrapresión sin pérdida en Kafka, degradación por prioridad (`trip.request` primero), partición por `entity_id` para evitar puntos calientes y prueba de carga antes de la demo.
