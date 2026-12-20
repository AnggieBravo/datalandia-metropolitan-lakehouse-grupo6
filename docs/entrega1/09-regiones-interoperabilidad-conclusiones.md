# 9. Escalabilidad a otras regiones, interoperabilidad y conclusiones

La plataforma se despliega en otra región metropolitana cambiando un parámetro, porque toda la infraestructura está descrita como código y ningún componente depende de un servicio exclusivo de GCP. El caso valora este punto de forma especial.

## Cómo se replica en otra región

- **Un módulo de OpenTofu por región.** Un solo módulo levanta GKE, Kafka, Flink, el lago y las APIs. Una nueva ciudad es una nueva instancia del módulo con su propio `region_id`.
- **Datos separados por región.** Cada región tiene su bucket y sus tópicos, con `region_id` en todos los esquemas. Lumina conserva la propiedad de los datos.
- **Modelos y código compartidos.** Los pipelines, las tablas oro y los modelos se versionan una vez y se reutilizan; solo se reentrenan con los datos de la nueva ciudad.
- **Costo previsible.** Una región con el mismo volumen supuesto cuesta unos USD 8.300 al mes; las cargas menores usan clústeres más pequeños.
- **Sin atadura a un proveedor.** Kubernetes, Kafka, Flink, Spark e Iceberg corren igual en otra nube o en un centro de datos propio. Solo cambian el almacenamiento de objetos y BigQuery, que es opcional.

## Cómo se exponen los datos al Front-End

| Necesidad del Front-End | Interfaz | Fuente de los datos |
| --- | --- | --- |
| Solicitar y cotizar un viaje | API REST con OpenAPI (`POST /v1/trip-requests`, `GET /v1/quotes`) | Valkey y PostGIS |
| Ver el vehículo en el mapa en vivo | WebSocket por viaje | Valkey, alimentado por Flink |
| Estado del viaje y pago | REST más eventos del servidor (SSE) | Kafka y tablas de pagos |
| Informes y tableros operativos | SQL sobre Trino y Superset | Capa oro de Iceberg |
| Agencias socias que quieren datos crudos | Tópicos de Kafka espejados con permisos de solo lectura | Kafka |

Todo acceso usa OAuth 2.0 con tokens JWT, límites de tasa por cliente y versionado de rutas (`/v1`). Las agencias reciben solo los tópicos y las tablas de su jurisdicción.

## Criterios de evaluación del caso

| Criterio | Respuesta de la arquitectura | Documento |
| --- | --- | --- |
| Escalabilidad: desfile en el condado central | Pre-escalado programado, contrapresión en Kafka, 6 veces el promedio absorbido | `05-stack-y-escalabilidad.md` |
| Fiabilidad: falla de un sensor OART | Detección por temporizador, respaldo con horario y sensores vecinos | `07-drp-ha.md` |
| Interoperabilidad: datos hacia el Front-End | REST, WebSockets, SSE y tópicos espejados | Este documento |
| Justificación de costos: más económico que conducir | USD 0,00028 por viaje y comparación del costo por km con la referencia TLC | `06-costos.md` |
| Estrategia open source | Núcleo 100% open source; BigQuery opcional | `05-stack-y-escalabilidad.md` |

## Conclusiones

La propuesta cubre las cuatro verticales con un solo Lakehouse, escala por capas, cuesta unos USD 8.300 al mes (más unos USD 1.400 de reserva ante desastres) y se puede copiar a otras ciudades. Los volúmenes y la mayoría de los precios de cómputo son supuestos que hay que validar con datos reales y con la calculadora de GCP.
