# 1. Contexto, alcance y supuestos de diseño

Lumina necesita un back-end de datos 100% open source que unifique a 12 agencias de transporte y sirva cuatro casos de uso. Proponemos un Lakehouse sobre GCP con Kafka y Flink para streaming, Spark para batch e Iceberg como formato de tablas.

## Las cuatro verticales del caso

| Vertical | Procesamiento | Objetivo de diseño | Fuentes clave |
| --- | --- | --- | --- |
| Decisiones en tiempo real | Streaming, baja latencia | Asignación de viaje en menos de 2 s (p95) | GPS en vivo, solicitudes, carga de trenes OART, tráfico |
| Planes diarios de recursos | Batch predictivo | Plan del día siguiente listo antes de las 05:00 | Históricos, demografía, eventos planificados, flota |
| Informes operativos | Analítico (OLAP) | Consultas de tablero en menos de 10 s | Costo por km, tiempos de espera, ingresos, ocupación |
| Mantenimiento proactivo | Predictivo (PdM) | Alerta de falla probable en menos de 5 min | Telemetría de vehículos y sensores de infraestructura |

Los objetivos de diseño son propuestas del grupo, no datos del caso.

## Supuestos de dimensionamiento

| Parámetro | Valor | Origen |
| --- | --- | --- |
| Residentes en la región metropolitana | 9 millones, 8 condados | Caso |
| Agencias de tránsito a unificar | 12 | Caso |
| Velocidad promedio en hora punta | 24 km/h | Caso |
| Viajes diarios gestionados por Lumina (año 1) | 1.000.000 | Supuesto |
| Mensajes por segundo, promedio | 10.000 (unos 864 millones de eventos al día) | Supuesto |
| Mensajes por segundo, hora punta / desfile | 30.000 / 60.000 (6 veces el promedio) | Supuesto |
| Tamaño medio de un mensaje | 300 bytes | Supuesto |
| Volumen crudo | 259 GB al día, 7,8 TB al mes, 94,6 TB en el año 1 | Cálculo |
| Compresión Parquet con zstd | 5 a 1, unos 19 TB curados en el año 1 | Supuesto |
