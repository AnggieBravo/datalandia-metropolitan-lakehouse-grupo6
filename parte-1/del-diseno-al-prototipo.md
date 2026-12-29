# Del diseño al prototipo

La **Entrega 1** propone la arquitectura que Lumina necesitaría en Google Cloud. Las **Entregas 2 y 3** construyen un prototipo con datos reales de las cuatro fuentes públicas, que corre en un solo equipo. Es la misma arquitectura, con los servicios administrados reemplazados por sus equivalentes locales. Este documento muestra la correspondencia.

| Pieza | Diseño en Google Cloud | Prototipo en un equipo local |
| --- | --- | --- |
| Entrada de datos en vivo | Pub/Sub | Un programa que reproduce solicitudes reales del 10 de enero de 2024 en tiempo acelerado y las deja como archivos |
| Procesamiento en tiempo real | Dataflow (Apache Beam) | Spark Structured Streaming, con la misma lógica: validar, enmascarar, cruzar con las zonas y agregar en ventanas de 1 minuto con marca de agua de 5 minutos |
| Procesamiento por lotes | Spark en Dataproc Serverless | Los mismos scripts de PySpark, ejecutados con `run_all.sh` |
| Orquestación | Cloud Composer (Airflow) | `run_all.sh` ejecuta los pasos en orden |
| Lakehouse | Parquet en Cloud Storage | Parquet en disco, en las carpetas bronce, plata y oro |
| Estado en vivo | Bigtable | Una base SQLite local que escribe el streaming y lee la API |
| Análisis | BigQuery | Tablas Parquet consultadas con DuckDB |
| Modelos predictivos | Vertex AI | Spark ML local: una línea base estacional frente a árboles de gradiente |
| Exposición | Cloud Run | API con FastAPI y tablero en el mismo equipo. Hay un script para llevarlos a Cloud Run, sin comprobar en una cuenta real |
| Infraestructura como código | Terraform u OpenTofu | Plantillas en `lumina-datalandia/gcp` |

## Qué está probado y qué no

- **Se ejecutó** en un equipo local: la ingesta de las cuatro fuentes, el procesamiento por lotes y en tiempo real, el modelo en estrella, los controles de calidad, la API, el tablero y las pruebas. Los resultados ya procesados vienen en el repositorio, para poder ver la demostración sin repetir el proceso.
- **Se desplegó en Google Cloud** la API y el tablero, en Cloud Run (servicio privado en `us-central1`, con `lumina-datalandia/gcp/deploy_cloudrun.sh`). Las capturas están en el informe de la parte 3, sección 10.3.
- **No se ha ejecutado** el resto de las plantillas de `lumina-datalandia/gcp` (Terraform, Dataflow, Composer y BigQuery): están escritas, pero no se han probado en un proyecto real.
- **Escala:** el prototipo procesa un mes de viajes reales (22,6 millones). La plataforma del diseño está dimensionada con la [calculadora de consumo](../parte-3/Lumina_Calculadora_de_Consumo.xlsx), que incluye escenarios de 3 y 10 veces el volumen.
- **Unidad geográfica:** el prototipo cruza las fuentes por condado (8 condados de DataLandia, con una tabla de equivalencias declarada). El diseño trabaja con celdas H3 que se agrupan en zonas y condados, y el condado es el nivel más grueso de esa jerarquía.
