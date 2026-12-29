# 5. Stack tecnológico y escalabilidad

El caso exige tecnologías y estándares abiertos. Por eso el código de la plataforma se escribe con motores abiertos (Apache Beam, Apache Spark, Apache Airflow, Parquet y SQL), y Google Cloud aporta la infraestructura administrada que los ejecuta. Así el equipo no opera servidores y la plataforma sigue siendo portable a otras regiones y a otras nubes.

## Qué aporta Google Cloud

- **Pub/Sub** recibe los eventos en vivo y absorbe los picos.
- **Dataflow** ejecuta los pipelines de Apache Beam en tiempo real, con autoescalado.
- **Dataproc Serverless** ejecuta Apache Spark en lotes, sin clústeres que administrar.
- **Cloud Composer** orquesta los procesos diarios con Apache Airflow.
- **Cloud Storage con BigLake** guarda el Lakehouse (bronce, plata y oro).
- **Bigtable** guarda el estado en vivo.
- **BigQuery** responde las consultas de los tableros.
- **Cloud Run** aloja la API, y **Vertex AI** sirve los modelos predictivos.
- **Dataplex**, **Cloud KMS**, **Secret Manager** e **IAM** cubren el catálogo, el cifrado y el acceso.

## Stack por capa

| Capa | Estándar abierto | Servicio de Google Cloud | Cómo se sale si hace falta |
| --- | --- | --- | --- |
| Bus de eventos | Mensajería publicar y suscribir (la API de Kafka es opcional) | Pub/Sub | Apache Kafka |
| Captura de cambios | CDC sobre bases transaccionales | Datastream | Debezium |
| Streaming | Apache Beam | Dataflow | Apache Flink o Spark con el ejecutor de Beam |
| Batch y modelos | Apache Spark | Dataproc Serverless | Spark en cualquier clúster |
| Orquestación | Apache Airflow | Cloud Composer | Airflow propio |
| Lakehouse | Parquet, con Apache Iceberg opcional | Cloud Storage con BigLake | Cualquier almacenamiento de objetos |
| Estado en vivo | API de HBase | Bigtable | HBase o Cassandra |
| Análisis | SQL estándar | BigQuery | Trino sobre Parquet o Iceberg |
| Modelos | MLlib y formatos abiertos de modelo | Vertex AI | MLflow |
| Exposición | OpenAPI, REST y WebSockets (FastAPI) | Cloud Run | Contenedores en cualquier lugar |
| Infraestructura como código | Terraform u OpenTofu | Terraform con Cloud Build | OpenTofu |

Pub/Sub, Bigtable, BigQuery y Vertex AI son servicios propietarios de Google. El código que corre sobre ellos (Beam, Spark, Airflow, SQL y Parquet) es abierto y portable, y cada servicio tiene un reemplazo abierto (última columna), con más trabajo de operación.

**Kafka frente a Pub/Sub:** con el volumen supuesto (unos 2,8 TiB al mes de entrada y salida), Pub/Sub cuesta unos USD 112 al mes. Un clúster Kafka propio tendría que dimensionarlo y operarlo el equipo. Si más adelante hace falta portabilidad total, se puede pasar a Kafka sin cambiar los pipelines de Beam.

## Escalabilidad en un desfile (12.800 mensajes por segundo, unos 3,6 MB/s)

| Capa | Mecanismo de escala |
| --- | --- |
| Pub/Sub | Escala solo; retiene 7 días si el procesamiento se atrasa |
| Dataflow | Autoescalado horizontal por rendimiento, con estado y puntos de control en Cloud Storage; el promedio es de 4 workers y la plantilla permite subir hasta 40 en un pico |
| Bigtable | Autoescalado de 1 a 6 nodos por clúster según el uso de CPU; las claves se reparten por condado y zona para evitar puntos calientes |
| API y WebSockets | Cloud Run escala de 1 a 50 instancias, con límites de tasa por cliente |
| Lakehouse | Cloud Storage escala solo |
| Análisis | BigQuery serverless |

Prácticas: pre-escalado programado 2 horas antes de eventos conocidos, degradación por prioridad (las solicitudes de viaje primero), reintentos idempotentes y prueba de carga antes de la demostración.
