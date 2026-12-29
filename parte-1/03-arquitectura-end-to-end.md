# 3. Diagrama de arquitectura end-to-end

Los datos fluyen por cinco capas: Fuentes, Ingesta, Cómputo, Almacenamiento y Exposición. El Lakehouse en Cloud Storage es el punto donde el streaming y el batch se encuentran.

```mermaid
flowchart TB
  subgraph FUENTES["1 · Fuentes"]
    S1["GPS y apps<br/>streaming"]
    S2["Sensores y OART<br/>streaming IoT"]
    S3["Mapas y eventos<br/>batch y API"]
    S4["Histórico y censo<br/>batch"]
    S5["Pagos y flota<br/>transaccional"]
  end
  subgraph INGESTA["2 · Ingesta"]
    I1["Pub/Sub<br/>un tópico por evento"]
    I2["Datastream<br/>captura de cambios"]
    I3["Storage Transfer<br/>y Cloud Run jobs"]
    I4["Cloud Composer<br/>Apache Airflow"]
  end
  subgraph COMPUTO["3 · Cómputo"]
    C1["Dataflow<br/>Apache Beam, tiempo real"]
    C2["Dataproc Serverless<br/>Apache Spark, batch"]
    C3["Vertex AI<br/>modelos predictivos"]
  end
  subgraph ALMACEN["4 · Almacenamiento"]
    A1["Cloud Storage + BigLake<br/>Parquet: bronce, plata, oro"]
    A2["Bigtable<br/>estado en vivo"]
    A3["BigQuery<br/>modelo en estrella"]
  end
  subgraph EXPOSICION["5 · Exposición"]
    E1["Cloud Run<br/>API REST y WebSocket"]
    E2["Looker Studio<br/>informes operativos"]
    E3["Vistas abiertas<br/>otras ciudades"]
  end

  S1 --> I1
  S2 --> I1
  S5 --> I2
  S3 --> I3
  S4 --> I3
  I2 --> C1
  I1 --> C1
  I4 -.->|orquesta| C2
  I3 --> C2
  C1 --> A2
  C1 --> A1
  A1 <--> C2
  C2 --> A3
  A1 --> C3
  C3 --> A3
  A2 --> E1
  A3 --> E1
  A3 --> E2
  A3 --> E3
```

**Transversal:** Dataplex (catálogo, linaje y calidad), IAM con mínimo privilegio, Secret Manager y llaves propias (CMEK), Cloud Monitoring, y Terraform u OpenTofu con Cloud Build para describir todo como código. Dos regiones para alta disponibilidad.

El camino rápido va de Pub/Sub a Dataflow y a Bigtable para decidir en menos de 2 s. El camino histórico va de Pub/Sub, Composer y Storage Transfer al Lakehouse, y de ahí a Spark, BigQuery y los modelos. La API lee del estado en vivo (Bigtable) y de las tablas oro (BigQuery).
