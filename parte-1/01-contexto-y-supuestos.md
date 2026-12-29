# 1. Contexto, alcance y supuestos de diseño

Lumina necesita un back-end de datos basado en tecnologías y estándares abiertos que unifique a 12 agencias de transporte y sirva cuatro casos de uso. Proponemos un Lakehouse sobre Google Cloud: Pub/Sub recibe los eventos, Dataflow (Apache Beam) los procesa en tiempo real, Spark los procesa en lotes y los datos quedan en Cloud Storage en formato Parquet, con BigQuery para el análisis.

## Las cuatro verticales del caso

| Vertical | Procesamiento | Objetivo de diseño | Fuentes clave |
| --- | --- | --- | --- |
| Decisiones en tiempo real | Streaming, baja latencia | Asignación de viaje en menos de 2 s (p95) | GPS en vivo, solicitudes, carga de trenes OART, tráfico |
| Planes diarios de recursos | Batch predictivo | Plan del día siguiente listo antes de las 05:00 | Históricos, demografía, eventos planificados, flota |
| Informes operativos | Analítico (OLAP) | Consultas de tablero en menos de 10 s | Costo por km, tiempos de espera, ingresos, ocupación |
| Mantenimiento proactivo | Predictivo (PdM) | Alerta de falla probable en menos de 5 min | Telemetría de vehículos y sensores de infraestructura |

Los objetivos de diseño son propuestas del grupo, no datos del caso.

## Supuestos de dimensionamiento

Los valores marcados como *medido* salen de los datos reales procesados en el prototipo. Son los mismos que usa la [calculadora de consumo](../parte-3/Lumina_Calculadora_de_Consumo.xlsx), para que el diseño y los costos cuenten la misma historia.

| Parámetro | Valor | Origen |
| --- | --- | --- |
| Residentes en la región metropolitana | 9 millones, 8 condados | Caso |
| Agencias de tránsito a unificar | 12 | Caso |
| Velocidad promedio en hora punta | 24 km/h | Caso |
| Viajes diarios gestionados por Lumina (año 1) | 701.159 | Medido: promedio diario de enero 2024 en los datos de NYC TLC |
| Eventos de negocio por viaje | 6 (solicitud, asignación, llegada, inicio, fin, pago), de 1.000 bytes | Supuesto |
| Vehículos en servicio (promedio) | 8.675, con posición GPS cada 5 s (300 bytes) | Derivado del plan diario del prototipo; la frecuencia es un supuesto |
| Sensores de infraestructura | 500 nodos, 60.000 lecturas por nodo al día (72 bytes cada una) | Medido en Array of Things; los 500 nodos son un supuesto |
| Mensajes por segundo, promedio | unos 2.100 (184 millones de eventos al día) | Cálculo |
| Mensajes por segundo, hora punta / desfile | unos 6.400 / 12.800 (3 y 6 veces el promedio) | Supuesto sobre el promedio |
| Volumen crudo | 51 GB al día, 1,4 TiB al mes, unos 17 TiB en el año 1 | Cálculo |
| Compresión Parquet con zstd | 5 a 1, unos 3,4 TiB curados en el año 1 | Supuesto |

El GPS es la mayor fuente de volumen: aporta cerca del 88% de los bytes. Por eso la plataforma está pensada para muchos mensajes pequeños y no para archivos grandes.
