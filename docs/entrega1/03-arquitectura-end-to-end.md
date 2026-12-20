# 3. P1 · Diagrama de arquitectura end-to-end

Los datos fluyen por cinco capas: Fuentes, Ingesta, Cómputo, Almacenamiento y Exposición. El Lakehouse Iceberg es el punto donde el streaming y el batch se encuentran. GitHub dibuja el diagrama de abajo directamente.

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
    I1["Gateway MQTT"]
    I2["Apache Kafka"]
    I3["Debezium CDC"]
    I4["Airflow + Spark"]
  end
  subgraph COMPUTO["3 · Cómputo"]
    C1["Apache Flink<br/>tiempo real"]
    C2["Apache Spark<br/>batch y planes"]
    C3["Spark ML + MLflow"]
    C4["dbt + Great Expectations"]
  end
  subgraph ALMACEN["4 · Almacenamiento"]
    A1["Lakehouse Iceberg<br/>GCS: bronce, plata, oro"]
    A2["Valkey<br/>estado en vivo"]
    A3["PostGIS<br/>geo y red OART"]
    A4["Trino + BigQuery<br/>OLAP"]
  end
  subgraph EXPOSICION["5 · Exposición"]
    E1["API REST (FastAPI)"]
    E2["WebSockets"]
    E3["Superset + Grafana"]
    E4["Modelos servidos"]
  end

  S1 --> I2
  S2 --> I1 --> I2
  S5 --> I3 --> I2
  S3 --> I4
  S4 --> I4
  I2 --> C1
  I2 -->|"Kafka Connect"| A1
  I4 --> A1
  C1 --> A2
  C1 --> A1
  A1 <--> C2
  A1 --> C3
  A1 --> C4
  C4 --> A1
  A1 --> A4
  A2 --> E1
  A2 --> E2
  A3 --> E1
  A4 --> E3
  C3 --> E4
```

**Transversal:** IAM y cifrado, catálogo y enmascaramiento, Prometheus y Grafana, OpenTofu sobre GKE.

El camino rápido va de Kafka a Flink y a Valkey para decidir en menos de 2 s. El camino histórico va de Kafka y Airflow al Lakehouse, y de ahí a Spark, dbt, Trino y los modelos. Las APIs leen del estado en vivo y de las tablas oro.
