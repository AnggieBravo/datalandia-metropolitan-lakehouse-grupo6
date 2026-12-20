# Trazabilidad: PDF del caso frente a este repositorio

Esta tabla verifica que cada requisito del PDF del caso (*Taller de Arquitectura Big Data: DataLandia Metropolitan*) tenga su lugar en la documentación de la Entrega 1.

## Tarea del caso (sección 6 del PDF)

| # | Tarea del caso | Dónde se cubre |
| --- | --- | --- |
| 1 | Fuentes de datos: identificación y clasificación | `entrega1/02-fuentes-e-integracion.md` |
| 2 | Ingesta: mecanismos para tiempo real y batch | `entrega1/04-ingesta-y-storage.md` |
| 3 | Procesamiento: diseño de pipelines streaming y batch | `entrega1/08-procesamiento-modelado-gobierno.md` (diseño; el código es de la Entrega 2) |
| 4 | Almacenamiento: tecnologías según volumen, velocidad y variedad | `entrega1/04-ingesta-y-storage.md` |
| 5 | Análisis y modelado: modelos predictivos y optimización | `entrega1/08-procesamiento-modelado-gobierno.md` |
| 6 | Seguridad y gobernanza: privacidad y calidad | `entrega1/08-procesamiento-modelado-gobierno.md` |
| 7 | Escalabilidad y fiabilidad | `entrega1/05-stack-y-escalabilidad.md` y `entrega1/07-drp-ha.md` |
| 8 | Tecnologías de código abierto | `entrega1/05-stack-y-escalabilidad.md` (columna de licencia) |

## Criterios de evaluación del caso (sección 7 del PDF)

| Criterio | Pregunta del caso | Dónde se responde |
| --- | --- | --- |
| Escalabilidad | ¿Puede manejar un pico durante un desfile en el condado central? | `entrega1/05-stack-y-escalabilidad.md` |
| Fiabilidad | ¿Qué pasa si falla un sensor de la red OART? | `entrega1/07-drp-ha.md` |
| Interoperabilidad | ¿Cómo se exponen los datos al Front-End? | `entrega1/09-regiones-interoperabilidad-conclusiones.md` |
| Justificación de costos | Debe ser "más económico que conducir" | `entrega1/06-costos.md` |
| Escalar a otras regiones (destacado en el caso) | Replicabilidad del modelo de negocio | `entrega1/09-regiones-interoperabilidad-conclusiones.md` |

## Las cuatro verticales del caso

| Vertical | Procesamiento | Dónde se cubre |
| --- | --- | --- |
| Decisiones en tiempo real | Streaming | Pipeline de Flink (`entrega1/08`) |
| Planes diarios de recursos | Batch predictivo | Pipeline de Spark con Airflow (`entrega1/08`) |
| Informes operativos | OLAP | Capa oro, Trino y BigQuery (`entrega1/04`) |
| Mantenimiento proactivo | Predictivo | Telemetría y modelos de anomalías (`entrega1/08`) |
