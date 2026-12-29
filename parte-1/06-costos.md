# 6. Justificación económica

La plataforma cuesta unos USD 3.600 al mes (unos USD 43.500 en el año 1), cerca de **USD 0,00017 por viaje** procesado, es decir, unos 17 centavos de dólar por cada 1.000 viajes.

El cálculo completo está en la [calculadora de consumo](../parte-3/Lumina_Calculadora_de_Consumo.xlsx). Cada supuesto tiene su origen (medido, derivado o supuesto), y al cambiar un valor todo se recalcula.

## Estimación mensual al cierre del año 1

| Componente | Qué hace | Supuesto | USD al mes |
| --- | --- | --- | --- |
| Bigtable | Estado en vivo con respuesta en milisegundos | 3 nodos en promedio entre 2 clústeres, y 100 GiB de SSD | 1.441 |
| Dataflow (streaming) | Valida, enmascara y agrega en ventanas | 4 workers de 4 vCPU y 15 GB, las 24 h | 962 |
| Cloud Run (API) | Expone los datos al Front-End | 420 millones de llamadas al mes (20 por viaje) y 2 instancias | 308 |
| Vertex AI | Predicciones en línea | 1 nodo, las 24 h | 160 |
| Cloud Composer 3 | Orquesta los procesos diarios | 3 DCU en promedio | 131 |
| Dataproc Serverless (batch) | Bronce, plata y oro cada noche | 64 DCU-hora al día | 115 |
| Pub/Sub | Recibe todos los eventos en vivo | 2,8 TiB al mes entre entrada y salida | 112 |
| Cloud Storage | Histórico en Parquet | 1,8 TiB almacenados en promedio | 37 |
| BigQuery: consultas | Informes operativos y análisis | 5 TiB leídos al mes | 25 |
| BigQuery: almacenamiento | Modelo en estrella | 200 GiB | 4 |
| Subtotal | | | 3.295 |
| Contingencia 10% (red, registros y monitoreo) | | | 329 |
| **Total** | | | **3.624** |

Los precios son de lista en la región us-central1, consultados el 23 de diciembre de 2026. Hay que confirmarlos en la calculadora oficial de Google Cloud antes de contratar.

## Costo por unidad

| Medida | Valor |
| --- | --- |
| Viajes al mes (701.159 por día) | 21 millones |
| Costo de plataforma por viaje | USD 0,00017 |
| Costo de plataforma por cada 1.000 viajes | USD 0,17 |
| Ticket promedio de un viaje por app (medido en TLC) | USD 26,95 |
| Costo de conducir un auto propio (AAA 2024) | USD 0,51 por km |

## Qué pasa si el volumen crece

| Volumen | Viajes por día | Total mensual (USD) | Por viaje (USD) |
| --- | --- | --- | --- |
| Base (1×) | 701.159 | 3.624 | 0,00017 |
| 3× | 2,1 millones | 10.233 | 0,00016 |
| 10× | 7 millones | 33.361 | 0,00016 |

El cálculo escala todo lo que depende del volumen de forma lineal, así que es una cota conservadora. El costo por viaje no sube al crecer.

## Dónde está el costo y cómo bajarlo

Bigtable y Dataflow suman casi tres cuartas partes del subtotal. Las palancas son:

| Palanca | Efecto |
| --- | --- |
| Ajustar el piso y el techo de nodos de Bigtable | Es el componente más caro; el autoescalado evita pagar el pico todo el día |
| Descuento por compromiso de uso en Dataflow y Bigtable | Reduce el precio de lista a cambio de comprometer un año |
| Parquet con zstd | Los datos crudos se reducen unas 5 veces en el lago |
| Ciclo de vida en Cloud Storage | Nearline a los 90 días y Coldline al año |
| Particionado y clustering de tablas en BigQuery | BigQuery cobra por bytes leídos |
| Tope de costo por consulta en BigQuery | Evita facturas inesperadas |

## Qué no incluye

- La alta disponibilidad entre regiones: la réplica de Bigtable sí está en el cálculo, pero no el sobrecosto del almacenamiento de doble región ni el tráfico entre regiones.
- Los precios de cómputo y de las llamadas a la API dependen de supuestos de carga que hay que validar con tráfico real.
- La salida de red hacia el Front-End y el costo del Front-End, que es otra RFP.

Fuentes: [Pub/Sub](https://cloud.google.com/pubsub/pricing), [Dataflow](https://cloud.google.com/dataflow/pricing), [Dataproc Serverless](https://cloud.google.com/dataproc-serverless/pricing), [Cloud Storage](https://cloud.google.com/storage/pricing), [BigQuery](https://cloud.google.com/bigquery/pricing), [Bigtable](https://cloud.google.com/bigtable/pricing), [Cloud Run](https://cloud.google.com/run/pricing), [Cloud Composer](https://cloud.google.com/composer/pricing) y [Vertex AI](https://cloud.google.com/vertex-ai/pricing).
