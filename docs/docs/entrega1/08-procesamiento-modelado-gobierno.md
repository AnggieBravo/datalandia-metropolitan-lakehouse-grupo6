# 8. Procesamiento, modelado y gobierno de datos (diseño)

Además de recibir y guardar los datos, la plataforma necesita pipelines que los procesen, modelos que los analicen y reglas que los protejan. Este documento describe el **diseño** de cada uno; su implementación en código es la siguiente etapa del proyecto.

## Pipelines de procesamiento

| Pipeline | Motor | Entrada | Pasos | Salida |
| --- | --- | --- | --- | --- |
| Streaming: decisiones en tiempo real | Apache Flink | Tópicos de Kafka (`vehicle.position`, `trip.request`, `oart.status`) | Validar contra el esquema, deduplicar, asignar celda H3 y zona, enriquecer con evento planificado y demografía, emparejar solicitud con vehículo | Valkey (estado en vivo) e Iceberg plata |
| Streaming: telemetría de mantenimiento | Apache Flink | `infra.telemetry` | Ventanas de 1 min, detección de sensor degradado, cálculo de indicadores | Alertas y Iceberg plata |
| Batch: planes diarios | Apache Spark con Airflow | Iceberg plata, históricos y eventos planificados | Predicción de demanda por zona y hora para el día siguiente, plan de flota y personal | Iceberg oro |
| Batch: modelado analítico | Spark y dbt | Iceberg plata | Construcción de tablas de hechos y dimensiones, pruebas de calidad | Iceberg oro (modelo en estrella) |

## Análisis y modelado

| Uso | Herramienta | Técnica propuesta |
| --- | --- | --- |
| Demanda por zona y hora (planes diarios) | Spark MLlib | Regresión con árboles de gradiente sobre históricos, calendario, eventos y demografía |
| Asignación y rutas multimodales | Google OR-Tools (Apache 2.0) | Optimización del emparejamiento solicitud-vehículo con restricciones de accesibilidad |
| Mantenimiento predictivo | Spark MLlib y MLflow | Detección de anomalías en vibración, sonido y temperatura; probabilidad de falla |
| Cuellos de botella de la red | Spark GraphFrames o consultas SQL | Velocidad por tramo y franja horaria frente a la referencia de 24 km/h |
| Versionado de modelos | MLflow | Registro de modelos, métricas y despliegue controlado |

## Seguridad y gobernanza

| Tema | Medida |
| --- | --- |
| Privacidad | `user_id` seudonimizado en el gateway; ubicación del viajero reducida a celda H3 antes de la capa analítica |
| Control de acceso | Roles de IAM por perfil (operador, analista, agencia socia, administrador); cada agencia ve solo su jurisdicción |
| Enmascaramiento | Columnas sensibles enmascaradas en las vistas de la capa oro para perfiles sin permiso |
| Dominios de datos | Dominios: viajes, flota, red OART, infraestructura, pagos y demografía, cada uno con un responsable |
| Catálogo y linaje | Catálogo de datos open source (por ejemplo DataHub u OpenMetadata) con linaje desde Kafka hasta las tablas oro |
| Calidad | Great Expectations en la capa plata (esquema, rangos, nulos, duplicados) y pruebas de dbt en la oro |
| Cifrado y auditoría | Cifrado en tránsito (TLS) y en reposo con llaves propias; registro de accesos |
| Propiedad de los datos | Lumina es propietaria de los datos; la empresa conserva la propiedad intelectual del software, como indica el caso |
