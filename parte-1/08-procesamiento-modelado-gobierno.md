# 8. Procesamiento, modelado y gobierno de datos

Además de recibir y guardar los datos, la plataforma necesita pipelines que los procesen, modelos que los analicen y reglas que los protejan. Este documento describe el diseño de cada uno. Su implementación en código, con datos reales, está en la carpeta [`lumina-datalandia/`](../lumina-datalandia/README.md) y se explica en los informes de las entregas 2 y 3.

## Pipelines de procesamiento

| Pipeline | Motor | Entrada | Pasos | Salida |
| --- | --- | --- | --- | --- |
| Streaming: decisiones en tiempo real | Dataflow (Apache Beam) | Tópicos de Pub/Sub (`solicitudes`, `gps-vehiculos`, `telemetria-oart`) | Validar, enmascarar datos personales, deduplicar, asignar celda H3, zona y condado, enriquecer con evento planificado y demografía, agregar en ventanas de 1 min con marca de agua de 5 min | Bigtable (estado en vivo) y Cloud Storage plata |
| Streaming: telemetría de mantenimiento | Dataflow (Apache Beam) | `telemetria-oart` | Ventanas de 1 min, detección de sensor degradado, cálculo de indicadores | Alertas y Cloud Storage plata |
| Batch: bronce, plata y oro | Apache Spark en Dataproc Serverless, orquestado con Cloud Composer | Cloud Storage bronce y plata, históricos y eventos planificados | Limpiar, enriquecer, cruzar las cuatro fuentes y construir las tablas de hechos y dimensiones, con controles de calidad antes de publicar | Cloud Storage oro (modelo en estrella) y BigQuery |
| Batch: planes diarios | Apache Spark, modelos servidos en Vertex AI | Tablas oro e históricos | Predicción de demanda por zona y hora para el día siguiente y plan de vehículos necesarios | BigQuery y la API |

## Análisis y modelado

| Uso | Herramienta | Técnica propuesta |
| --- | --- | --- |
| Demanda por zona y hora (planes diarios) | Spark MLlib | Dos modelos compiten: una línea base estacional y árboles de gradiente. Gana el de menor error en la validación |
| Asignación y rutas multimodales | Google OR-Tools (Apache 2.0) | Optimización del emparejamiento solicitud-vehículo con restricciones de accesibilidad. Es una propuesta de diseño, sin implementar en el prototipo |
| Mantenimiento predictivo | Spark MLlib | Detección de anomalías en vibración, sonido y temperatura; alertas con prioridad |
| Cuellos de botella de la red | SQL en BigQuery | Velocidad por tramo y franja horaria frente a la referencia de 24 km/h |
| Versionado de modelos | Vertex AI Model Registry | Registro de modelos, métricas y despliegue controlado |

## Seguridad y gobernanza

| Tema | Medida |
| --- | --- |
| Privacidad | El identificador del pasajero se reemplaza por un código irreversible (SHA-256 con sal) y del teléfono solo quedan los últimos cuatro dígitos, antes de escribir en disco. La ubicación del viajero se reduce a celda H3 antes de la capa analítica |
| Control de acceso | Permisos por grupo en IAM, seguridad por fila en BigQuery y etiquetas de política por columna. Cinco perfiles: autoridad de Lumina, operador de condado (ve solo su condado), analista, proveedor del Front-End y público |
| Enmascaramiento | Las columnas sensibles se enmascaran según el perfil. Las vistas abiertas no muestran celdas con menos de 10 viajes, para que no se pueda reconstruir el trayecto de una persona |
| Dominios de datos | Cuatro dominios: movilidad, infraestructura, territorio y población, y referencia de tráfico. Cada uno tiene un dueño de negocio y un custodio técnico |
| Catálogo y linaje | Dataplex registra el catálogo y el linaje entre tablas, desde el bronce hasta las tablas oro |
| Calidad | Controles por capa: completitud, integridad, validez, unicidad, consistencia, cobertura y privacidad. Los registros rechazados quedan en cuarentena con su motivo, y una falla crítica detiene la publicación |
| Cifrado y auditoría | Cifrado en tránsito (TLS) y en reposo con llaves propias (Cloud KMS), secretos en Secret Manager y registro de accesos |
| Propiedad de los datos | Lumina es propietaria de los datos; la empresa conserva la propiedad intelectual del software, como indica el caso. Los datos viven en buckets y tablas de Lumina, y el código en un repositorio aparte |
