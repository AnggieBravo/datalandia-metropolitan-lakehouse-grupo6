# 7. Examen · Justificación económica

La plataforma cuesta unos USD 8.300 al mes (unos USD 100.000 en el año 1), cerca de **USD 0,00028 por viaje** procesado.

## Estimación mensual al cierre del año 1

| Componente | Supuesto | USD al mes |
| --- | --- | --- |
| Cómputo base 24 h | 192 vCPU y 768 GB de RAM, con compromiso de 1 año | 4.309 |
| Autoescalado en picos | 128 vCPU adicionales durante 40 h al mes | 250 |
| Spark batch en Dataproc con VMs Spot | 128 vCPU durante 4 h al día | 262 |
| Cloud Storage | 18,9 TB curados en Standard, 30 días de crudo en Standard y el resto en Coldline | 1.215 |
| BigQuery | 100 TiB leídos al mes, 1 TiB gratis, a USD 6,25 por TiB | 619 |
| Salida de red | 5 TB al mes a USD 0,12 por GB | 600 |
| Subtotal | | 7.255 |
| Contingencia 15% | | 1.088 |
| **Total** | | **8.343** |

Los precios de Cloud Storage, BigQuery, Pub/Sub y red son de lista. El precio del cómputo (aprox. USD 0,032 por vCPU-hora y 0,0042 por GB-hora, 37% de descuento a 1 año, 65% en Spot) es una referencia aproximada que debe confirmarse en la calculadora de precios de GCP.

## Costo por unidad

| Medida | Valor |
| --- | --- |
| Viajes al mes (1.000.000 por día) | 30 millones |
| Costo de datos por viaje | USD 0,00028 |
| Costo de datos por cada 1.000 viajes | USD 0,28 |

## Palancas de optimización

| Palanca | Efecto | Ahorro estimado al mes |
| --- | --- | --- |
| Compromiso de uso de 1 año | 37% menos en 192 vCPU | USD 2.531 |
| VMs Spot en Spark | 65% menos que a demanda | USD 488 |
| Ciclo de vida en Cloud Storage: crudo a Coldline tras 30 días | USD 0,006 por GB en lugar de 0,026 | USD 1.724 |
| Parquet con zstd | 94,6 TB crudos quedan en unos 18,9 TB curados | Incluido |
| Particionado y clustering de tablas oro | BigQuery cobra por bytes leídos | Reduce los 100 TiB |
| Tope de costo por consulta en BigQuery | Evita facturas inesperadas | Control de riesgo |

Fuentes: [Cloud Storage pricing](https://cloud.google.com/storage/pricing), [BigQuery pricing](https://cloud.google.com/bigquery/pricing), [Pub/Sub pricing](https://cloud.google.com/pubsub/pricing). Consultadas el 19-dic-2026.
