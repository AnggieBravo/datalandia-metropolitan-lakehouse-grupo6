# 4. Definición de ingesta y almacenamiento

Todo lo rápido pasa por Apache Kafka y todo lo histórico termina en un Lakehouse Apache Iceberg sobre Cloud Storage. Los motores especializados (Valkey, PostGIS, Trino) se alimentan de ese flujo y no son fuentes de verdad.

## Mecanismos de captura

| Carril | Herramienta | Garantía | Destino |
| --- | --- | --- | --- |
| Streaming IoT y vehículos | Gateway MQTT (VerneMQ) con TLS y autenticación por dispositivo | Al menos una vez, con deduplicación por id de evento | Kafka |
| Streaming de apps | API HTTPS y WebSocket detrás de un balanceador | Al menos una vez | Kafka |
| Transaccional (pagos, flota) | Debezium sobre Kafka Connect | Orden por clave primaria | Kafka |
| Batch (históricos, demografía, eventos) | Apache Airflow con trabajos de Spark, carga incremental | Reintentos idempotentes | Cloud Storage (zona de aterrizaje) |
| Kafka hacia el lago | Kafka Connect con el sink de Iceberg | Exactamente una vez por escritura atómica | Iceberg, capa bronce |

Tópicos de Kafka: `vehicle.position`, `trip.request`, `oart.status`, `infra.telemetry`, `payments.cdc`. Se particionan por `entity_id`, replican 3 veces en 3 zonas (`min.insync.replicas = 2`) y retienen 7 días.

## Motores de almacenamiento

| Motor | Tipo | Rol | Qué guarda | Por qué este |
| --- | --- | --- | --- | --- |
| Apache Iceberg en Cloud Storage | Lakehouse | Fuente de verdad histórica | Bronce, plata y oro | Formato abierto, ACID, viaje en el tiempo; lo leen Spark, Flink, Trino y BigQuery |
| Valkey (compatible con Redis) | NoSQL clave-valor en memoria | Estado en vivo | Posición actual de cada vehículo, cola de solicitudes | Lecturas en milisegundos |
| PostGIS sobre PostgreSQL | Relacional geoespacial | Red y zonas | Red vial, estaciones OART, zonas H3 | Consultas espaciales maduras |
| Trino y BigQuery | Motor OLAP | Informes bajo demanda | Lectura de tablas oro de Iceberg | Trino es open source y portable; BigQuery acelera tableros |

## Por qué un Lakehouse y no otra opción

| Opción | Qué aporta | Por qué no basta por sí sola |
| --- | --- | --- |
| Data Lake (archivos crudos) | Guarda todo a bajo costo | Sin transacciones ni control de calidad; corregir o consultar datos es lento y frágil |
| Data Warehouse | Consultas SQL muy rápidas | Guardar cerca de 95 TB al año de eventos crudos sale caro, y sirve poco para streaming y modelos |
| NoSQL | Lecturas en milisegundos | No sirve para análisis histórico de gran volumen |
| **Lakehouse (elegido)** | Almacenamiento barato de lago, con transacciones, esquemas y SQL | Es la base de todo; se completa con Valkey para lo inmediato y BigQuery para tableros |

## Capas del Lakehouse

- **Bronce:** copia cruda e inmutable de cada evento; 30 días en Standard y luego en Coldline.
- **Plata:** eventos deduplicados, validados y enriquecidos con celda H3, zona y condado.
- **Oro:** tablas listas para negocio: viajes, telemetría por hora, costo por km y ocupación por zona.
