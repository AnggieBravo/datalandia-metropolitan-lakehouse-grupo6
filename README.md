# DataLandia Metropolitan — Plataforma de datos para movilidad inteligente

> Convertir millones de señales de la ciudad en decisiones de tránsito en tiempo real

![Estado](https://img.shields.io/badge/Entrega%201-dise%C3%B1o%20de%20arquitectura-1e9e5a)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white)
![Flink](https://img.shields.io/badge/Apache%20Flink-E6526F?logo=apacheflink&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Iceberg](https://img.shields.io/badge/Apache%20Iceberg-3b82c4)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-4285F4?logo=googlecloud&logoColor=white)

Proyecto final del curso **Taller de Arquitectura Big Data** (UTEC, Sección 1), Grupo 6.

## 🚦 El reto

**Lumina** es la autoridad de tránsito unificada de **DataLandia Metropolitan**. Cada día recibe datos de buses y apps con GPS, sensores de tráfico, mapas, eventos y registros históricos. Esos datos llegan de formas distintas y a velocidades distintas, y hoy no se pueden cruzar para decidir a tiempo. Lumina necesita una plataforma que los junte, los ordene y los ponga al servicio de quienes operan la ciudad.

## 💡 Nuestra propuesta

Una plataforma de datos tipo **Lakehouse**, construida con tecnologías abiertas (Kafka, Flink, Spark, Apache Iceberg) y ejecutada sobre **Google Cloud**. Usamos software abierto para no depender de un solo proveedor, y la nube para no tener que operar servidores propios.

Con ella, Lumina puede:

- **Reaccionar en tiempo real:** detectar congestión o incidentes y ajustar rutas mientras ocurren.
- **Planificar cada día:** preparar la operación del día siguiente con los datos del anterior.
- **Informar a la gerencia:** reportes operativos para ver qué pasó y dónde mejorar.
- **Anticipar fallas:** mantenimiento predictivo de flota y sensores antes de que fallen.

## 🗺️ Vista general

```mermaid
flowchart LR
  F["<b>Fuentes</b><br/>GPS y apps<br/>Sensores IoT y OART<br/>Mapas y eventos<br/>Históricos y censo"]
  I["<b>Ingesta</b><br/>VerneMQ<br/>Apache Kafka<br/>Debezium<br/>Airflow"]
  C["<b>Cómputo</b><br/>Apache Flink<br/>Apache Spark<br/>dbt"]
  A["<b>Almacenamiento</b><br/>Lakehouse Iceberg<br/>Valkey y PostGIS<br/>BigQuery"]
  E["<b>Exposición</b><br/>API REST<br/>WebSockets<br/>Superset y Grafana"]
  F --> I --> C --> A --> E
  classDef src fill:#e8f1fd,stroke:#4285f4,color:#1a1a1a
  classDef proc fill:#fff4e0,stroke:#f5a623,color:#1a1a1a
  classDef store fill:#e6f6ec,stroke:#1e9e5a,color:#1a1a1a
  classDef out fill:#f3e8fd,stroke:#8e44ad,color:#1a1a1a
  class F src
  class I,C proc
  class A store
  class E out
```

El diagrama completo, con todos los flujos, está en el [documento 3](docs/entrega1/03-arquitectura-end-to-end.md).

## 📊 Los números que sostienen el diseño

Son supuestos propios del equipo, explicados en el informe.

| Concepto | Valor |
| --- | --- |
| Viajes por día | 1.000.000 |
| Mensajes por segundo | 10.000 en promedio, 60.000 en un desfile |
| Datos acumulados en el primer año | cerca de 95 TB |
| Costo mensual de operación | cerca de USD 8.300 |
| Costo por viaje procesado | cerca de USD 0,0003 |

## 🧱 Cómo está construida

| Capa | Qué hace | Tecnología |
| --- | --- | --- |
| Fuentes | Entregan los datos | GPS y apps, sensores IoT y OART, mapas y eventos, históricos y censo |
| Ingesta | Recibe los datos, en vivo o por lotes | VerneMQ, Apache Kafka, Debezium, Airflow |
| Cómputo | Limpia, cruza y analiza | Apache Flink (tiempo real), Apache Spark (lotes y modelos), dbt |
| Almacenamiento | Guarda los datos en tres niveles de calidad: bronce, plata y oro | Apache Iceberg en Cloud Storage, Valkey, PostGIS, BigQuery |
| Exposición | Entrega la información a las personas y aplicaciones | FastAPI, WebSockets, Superset, Grafana |
| Seguridad y operación | Protege, monitorea y recupera | IAM, cifrado, Prometheus, OpenTofu |

## 📂 Qué hay en este repositorio

El informe completo de la arquitectura está en [`docs/entrega1`](docs/entrega1/README.md):

1. [Contexto y supuestos](docs/entrega1/01-contexto-y-supuestos.md)
2. [Fuentes de datos y cómo se integran](docs/entrega1/02-fuentes-e-integracion.md)
3. [Diagrama de arquitectura de punta a punta](docs/entrega1/03-arquitectura-end-to-end.md)
4. [Ingesta y almacenamiento](docs/entrega1/04-ingesta-y-storage.md)
5. [Tecnologías elegidas y cómo escala en picos de demanda](docs/entrega1/05-stack-y-escalabilidad.md)
6. [Costos](docs/entrega1/06-costos.md)
7. [Recuperación ante desastres y alta disponibilidad](docs/entrega1/07-drp-ha.md)
8. [Procesamiento, modelado y gobierno de datos](docs/entrega1/08-procesamiento-modelado-gobierno.md)
9. [Otras regiones, interoperabilidad y conclusiones](docs/entrega1/09-regiones-interoperabilidad-conclusiones.md)

Si prefieres empezar por el diagrama, abre el documento 3.

## 🔎 Datos de referencia

Para probar el diseño usamos conjuntos públicos de movilidad: NYC TLC Trip Record Data, Uber Movement, Array of Things y el censo del INE de Chile. Se asignan a una tabla de zonas de DataLandia para poder cruzarlos.

## 👥 Equipo (Grupo 6)

- Anggie Bravo
- Heidi Guevara
