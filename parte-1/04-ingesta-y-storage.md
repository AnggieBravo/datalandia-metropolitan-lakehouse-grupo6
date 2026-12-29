# 4. Definición de ingesta y almacenamiento

Todo lo rápido pasa por Pub/Sub y todo lo histórico termina en un Lakehouse de archivos Parquet sobre Cloud Storage. Bigtable y BigQuery se alimentan de ese flujo y no son fuentes de verdad.

## Mecanismos de captura

| Carril | Herramienta | Garantía | Destino |
| --- | --- | --- | --- |
| Streaming IoT y vehículos | HTTPS hacia Pub/Sub, con autenticación por dispositivo | Entrega exactamente una vez a nivel de suscripción, con deduplicación por id de evento | Pub/Sub |
| Streaming de apps | API en Cloud Run detrás de un balanceador, hacia Pub/Sub | Al menos una vez, con deduplicación por id de evento | Pub/Sub |
| Transaccional (pagos, flota) | Datastream (captura de cambios) | Orden por clave primaria | Dataflow |
| Batch (históricos, demografía, eventos) | Cloud Composer (Airflow), Storage Transfer y trabajos de Cloud Run, con carga incremental | Reintentos idempotentes | Cloud Storage (zona de aterrizaje) |
| Pub/Sub hacia el lago | Dataflow | Escritura idempotente | Cloud Storage, capa bronce |

Tópicos de Pub/Sub, uno por tipo de evento: `solicitudes`, `gps-vehiculos`, `telemetria-oart` y `pagos`. Retienen los mensajes 7 días, lo que permite reprocesar después de un incidente. Cada suscripción tiene una cola de mensajes muertos a la que pasa un mensaje tras 5 intentos fallidos.

Si algún dispositivo solo habla MQTT, un broker liviano en Cloud Run traduce sus mensajes a Pub/Sub. Google Cloud no tiene un servicio MQTT administrado desde que cerró IoT Core en 2023.

## Motores de almacenamiento

| Motor | Tipo | Rol | Qué guarda | Por qué este |
| --- | --- | --- | --- | --- |
| Cloud Storage con BigLake (Parquet, con Apache Iceberg como opción) | Lakehouse | Fuente de verdad histórica | Bronce, plata y oro | Formato abierto que leen Spark, Beam, BigQuery y otros motores |
| Bigtable | NoSQL de baja latencia | Estado en vivo | Demanda y posición actual por condado y zona, con 2 clústeres replicados | Lecturas en milisegundos y autoescalado |
| BigQuery | Almacén analítico | Informes bajo demanda | Modelo en estrella particionado, vistas y tablas de zonas y condados | Consultas SQL rápidas sin administrar servidores |

Las zonas, los condados y las celdas H3 viven como tablas de referencia en BigQuery y se cargan en memoria en Dataflow. No hace falta una base geoespacial aparte.

## Por qué un Lakehouse y no otra opción

| Opción | Qué aporta | Por qué no basta por sí sola |
| --- | --- | --- |
| Data Lake (archivos crudos) | Guarda todo a bajo costo | Sin transacciones ni control de calidad; corregir o consultar datos es lento y frágil |
| Data Warehouse | Consultas SQL muy rápidas | Guardar cerca de 17 TiB al año de eventos crudos sale caro, y sirve poco para streaming y modelos |
| NoSQL | Lecturas en milisegundos | No sirve para análisis histórico de gran volumen |
| **Lakehouse (elegido)** | Almacenamiento barato de lago, con esquemas y SQL | Es la base de todo; se completa con Bigtable para lo inmediato y BigQuery para tableros |

## Capas del Lakehouse

- **Bronce:** copia cruda e inmutable de cada evento, con su fuente, archivo y fecha de ingesta.
- **Plata:** eventos deduplicados, validados y enriquecidos con celda H3, zona y condado. Los registros rechazados no se borran: quedan en cuarentena con su motivo.
- **Oro:** tablas listas para negocio: viajes, telemetría por hora, costo por km y ocupación por zona.

Los buckets son de doble región (Iowa y Carolina del Sur), con versionado. Los datos pasan a Nearline a los 90 días y a Coldline al año.
