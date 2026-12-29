# 9. Escalabilidad a otras regiones, interoperabilidad y conclusiones

La plataforma se despliega en otra región metropolitana cambiando un parámetro, porque toda la infraestructura está descrita como código y la lógica de datos está escrita con motores abiertos. Es un punto clave para el negocio de la empresa.

## Cómo se replica en otra región

- **Un módulo de Terraform u OpenTofu por región.** Un solo módulo levanta los buckets, los tópicos de Pub/Sub, Bigtable, los conjuntos de datos de BigQuery y la API. Una nueva ciudad es una nueva instancia del módulo, con su propio nombre de región metropolitana.
- **Datos separados por región.** Cada región tiene sus buckets y sus tópicos, con un identificador de región en todos los esquemas. Lumina conserva la propiedad de los datos.
- **Modelos y código compartidos.** Los pipelines, las tablas oro y los modelos se versionan una vez y se reutilizan; solo se reentrenan con los datos de la nueva ciudad.
- **Costo previsible.** Una región con el mismo volumen supuesto cuesta unos USD 3.600 al mes, y el costo por viaje se mantiene al crecer el volumen. Las cargas menores usan menos nodos y workers.
- **Portabilidad.** El código de Beam, Spark, Airflow, SQL y Parquet corre igual en otra nube o en un centro de datos propio. Lo que cambia son los servicios propietarios (Pub/Sub, Bigtable, BigQuery y Vertex AI), que tienen reemplazos abiertos como Kafka, HBase, Trino y MLflow, con más trabajo de operación.

## Cómo se exponen los datos al Front-End

| Necesidad del Front-End | Interfaz | Fuente de los datos |
| --- | --- | --- |
| Solicitar y cotizar un viaje | API REST con OpenAPI, en Cloud Run | Bigtable y tablas de referencia |
| Ver el vehículo en el mapa en vivo | WebSocket por viaje | Bigtable, alimentado por Dataflow |
| Estado del viaje y pago | REST más eventos del servidor (SSE) | Pub/Sub y tablas de pagos |
| Informes y tableros operativos | SQL sobre BigQuery y Looker Studio | Capa oro |
| Agencias socias que quieren datos crudos | Suscripciones de Pub/Sub de solo lectura o vistas autorizadas en BigQuery | Pub/Sub y BigQuery |

Todo acceso pasa por un API Gateway con OAuth 2.0 y tokens JWT, límites de tasa por cliente y versionado de rutas (`/v1`). Las agencias reciben solo las suscripciones y las tablas de su jurisdicción. El prototipo usa claves de demostración en lugar de OAuth.

## Las preguntas clave del caso

| Tema | Respuesta de la arquitectura | Documento |
| --- | --- | --- |
| Escalabilidad: desfile en el condado central | Pre-escalado programado, autoescalado de Dataflow y Bigtable, y 6 veces el promedio absorbido | `05-stack-y-escalabilidad.md` |
| Fiabilidad: falla de un sensor OART | Detección por intervalos sin lectura, respaldo con horario y sensores vecinos | `07-drp-ha.md` |
| Interoperabilidad: datos hacia el Front-End | REST, WebSockets, SSE y suscripciones de solo lectura | Este documento |
| Justificación de costos: más económico que conducir | USD 0,00017 por viaje y comparación del costo por km con la referencia TLC | `06-costos.md` |
| Estrategia de código abierto | Pipelines escritos con Beam, Spark, Airflow, SQL y Parquet; los servicios propietarios tienen reemplazo abierto | `05-stack-y-escalabilidad.md` |

## Conclusiones

La propuesta cubre las cuatro verticales con un solo Lakehouse, escala por capas, cuesta unos USD 3.600 al mes y se puede copiar a otras ciudades. Los volúmenes medidos salen de datos reales de cuatro fuentes públicas; la frecuencia del GPS, el número de sensores y la mayoría de los precios de cómputo son supuestos que hay que validar con tráfico real y con la calculadora de Google Cloud.
