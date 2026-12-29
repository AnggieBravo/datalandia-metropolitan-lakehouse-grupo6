# DataLandia Metropolitan — Plataforma de datos para movilidad inteligente

> Convertir millones de señales de la ciudad en decisiones de tránsito en tiempo real

![Estado](https://img.shields.io/badge/Entregas-1%20a%203-1e9e5a)
![Apache Beam](https://img.shields.io/badge/Apache%20Beam-F37726)
![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![Parquet](https://img.shields.io/badge/Parquet-50ABF1)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-4285F4?logo=googlecloud&logoColor=white)

Proyecto final del curso **Taller de Arquitectura Big Data**, Grupo 6.

## 📌 Resumen ejecutivo

Lumina necesita decidir en tiempo real, planificar el día siguiente, informar a la gerencia y anticipar fallas, con datos que hoy llegan por separado. Diseñamos una plataforma de datos sobre Google Cloud y construimos un prototipo funcional que procesa datos reales de cuatro fuentes públicas.

| | |
| --- | --- |
| **Qué se construyó** | Procesamiento por lotes y en tiempo real, un modelo analítico en estrella, gobierno de datos, una API y un tablero de operaciones |
| **Escala probada** | 21,7 millones de viajes válidos de enero de 2024; 892.626 registros dudosos apartados a cuarentena, cada uno con su motivo |
| **Tiempo real** | 17.349 solicitudes en 30 ventanas de 1 minuto; una prueba de pico de 99.260 eventos se procesó en 19 segundos |
| **Planificación** | Plan de vehículos para el día siguiente, con dos modelos que compiten y gana el de menor error |
| **Calidad y gobierno** | 10 de 11 controles de calidad en verde y el resto como aviso; cinco perfiles de acceso; datos personales enmascarados antes de guardarse |
| **Costo de operar** | Unos USD 3.600 al mes, USD 0,00017 por viaje; con 10 veces el volumen, unos USD 33.400 al mes |
| **Comprobado en Google Cloud** | La API y el tablero se desplegaron en Cloud Run (servicio privado, `us-central1`) y responden con los datos reales; las capturas están en el informe, sección 10.3 |
| **Qué falta** | Ejecutar en un proyecto real el resto de las plantillas de `gcp/` (Terraform, Dataflow, Composer y BigQuery): están escritas, pero no se han comprobado |

## 🚦 El reto

**Lumina** es la autoridad de tránsito unificada de **DataLandia Metropolitan**. Cada día recibe datos de buses y apps con GPS, sensores de tráfico, mapas, eventos y registros históricos. Esos datos llegan de formas distintas y a velocidades distintas, y hoy no se pueden cruzar para decidir a tiempo. Lumina necesita una plataforma que los junte, los ordene y los ponga al servicio de quienes operan la ciudad.

## 💡 Nuestra propuesta

Una plataforma de datos tipo **Lakehouse** sobre **Google Cloud**. El código se escribe con motores y formatos abiertos (Apache Beam, Apache Spark, Apache Airflow, SQL y Parquet), y Google Cloud aporta la infraestructura administrada que los ejecuta. Así el equipo no opera servidores y la plataforma se puede llevar a otras ciudades.

Con ella, Lumina puede:

- **Reaccionar en tiempo real:** detectar congestión o incidentes y ajustar rutas mientras ocurren.
- **Planificar cada día:** preparar la operación del día siguiente con los datos del anterior.
- **Informar a la gerencia:** reportes operativos para ver qué pasó y dónde mejorar.
- **Anticipar fallas:** mantenimiento predictivo de flota y sensores antes de que fallen.

## 🗺️ Vista general

```mermaid
flowchart LR
  F["<b>Fuentes</b><br/>GPS y apps<br/>Sensores IoT y OART<br/>Mapas y eventos<br/>Históricos y censo"]
  I["<b>Ingesta</b><br/>Pub/Sub<br/>Datastream<br/>Cloud Composer"]
  C["<b>Cómputo</b><br/>Dataflow (Beam)<br/>Dataproc (Spark)<br/>Vertex AI"]
  A["<b>Almacenamiento</b><br/>Lakehouse en Cloud Storage<br/>Bigtable<br/>BigQuery"]
  E["<b>Exposición</b><br/>API REST y WebSocket<br/>Looker Studio<br/>Vistas abiertas"]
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

El diagrama completo, con todos los flujos, está en el [documento 3](parte-1/03-arquitectura-end-to-end.md).

## 📊 Los números que sostienen el diseño

Salen de los datos reales procesados en el prototipo y de la [calculadora de consumo](parte-3/Lumina_Calculadora_de_Consumo.xlsx). Las frecuencias de GPS y de sensores son supuestos explicados en el informe.

| Concepto | Valor |
| --- | --- |
| Viajes por día | 701.159 (medido en enero 2024) |
| Mensajes por segundo | unos 2.100 en promedio y 12.800 en un desfile |
| Datos acumulados en el primer año | unos 17 TiB crudos y 3,4 TiB curados |
| Costo mensual de operación | cerca de USD 3.600 |
| Costo por viaje procesado | cerca de USD 0,00017 |

## 🧱 Cómo está construida

| Capa | Qué hace | Tecnología |
| --- | --- | --- |
| Fuentes | Entregan los datos | GPS y apps, sensores IoT y OART, mapas y eventos, históricos y censo |
| Ingesta | Recibe los datos, en vivo o por lotes | Pub/Sub, Datastream, Storage Transfer, Cloud Composer (Airflow) |
| Cómputo | Limpia, cruza y analiza | Dataflow con Apache Beam (tiempo real), Apache Spark en Dataproc Serverless (lotes), Vertex AI |
| Almacenamiento | Guarda los datos en tres niveles de calidad: bronce, plata y oro | Parquet en Cloud Storage con BigLake, Bigtable, BigQuery |
| Exposición | Entrega la información a las personas y aplicaciones | API en Cloud Run (REST y WebSocket), Looker Studio |
| Seguridad y operación | Protege, monitorea y recupera | IAM, Cloud KMS, Dataplex, Cloud Monitoring, Terraform |

## 🗂️ Mapa del repositorio

```
README.md                         esta portada
parte-1/                          diseño de la arquitectura (9 capítulos)
parte-2/                          informe de pipelines, modelado y gobierno (Word)
parte-3/                          informe final con capturas, presentación y calculadora de consumo
lumina-datalandia/                el código funcional
  src/                            ingesta, lotes, tiempo real, gobierno de datos y API
  dashboard/                      el tablero
  data/                           resultados ya procesados, para ver la demostración
  gcp/                            plantillas y scripts para Google Cloud
  docs/                           diagramas, capturas y datos de origen
  tests/                          pruebas
```

## 🧭 Cómo recorrer este repositorio

1. **Entender el diseño (5 minutos):** el diagrama de la arquitectura está en [`parte-1/03-arquitectura-end-to-end.md`](parte-1/03-arquitectura-end-to-end.md), y el costo en [`parte-1/06-costos.md`](parte-1/06-costos.md).
2. **Ver los resultados:** el informe de la [parte 2](parte-2) explica los pipelines, y el de la [parte 3](parte-3) muestra la demostración con capturas.
3. **Probar el prototipo:** sigue los pasos de la sección «Cómo ejecutar el prototipo», más abajo.

## 📂 Qué hay en este repositorio

| Carpeta | Qué contiene |
| --- | --- |
| [`parte-1`](parte-1/README.md) | **Entrega 1.** Informe de diseño de la arquitectura, en 9 capítulos |
| [`parte-2`](parte-2) | **Entrega 2.** Informe de pipelines, modelado y gobierno de datos |
| [`parte-3`](parte-3) | **Entrega 3.** Informe final con capturas, presentación y calculadora de consumo |
| [`lumina-datalandia/`](lumina-datalandia/README.md) | **Código funcional** de las entregas 2 y 3: ingesta, procesamiento por lotes y en tiempo real, modelo en estrella, gobierno de datos, API y tablero |

Si quieres ver cómo se conecta el diseño con el prototipo, lee [Del diseño al prototipo](parte-1/del-diseno-al-prototipo.md).

El informe de diseño (Entrega 1) se lee en este orden:

1. [Contexto y supuestos](parte-1/01-contexto-y-supuestos.md)
2. [Fuentes de datos y cómo se integran](parte-1/02-fuentes-e-integracion.md)
3. [Diagrama de arquitectura de punta a punta](parte-1/03-arquitectura-end-to-end.md)
4. [Ingesta y almacenamiento](parte-1/04-ingesta-y-storage.md)
5. [Tecnologías elegidas y cómo escala en picos de demanda](parte-1/05-stack-y-escalabilidad.md)
6. [Costos](parte-1/06-costos.md)
7. [Recuperación ante desastres y alta disponibilidad](parte-1/07-drp-ha.md)
8. [Procesamiento, modelado y gobierno de datos](parte-1/08-procesamiento-modelado-gobierno.md)
9. [Otras regiones, interoperabilidad y conclusiones](parte-1/09-regiones-interoperabilidad-conclusiones.md)

Si prefieres empezar por el diagrama, abre el documento 3.

## ▶️ Cómo ejecutar el prototipo

El repositorio trae los resultados ya procesados (`lumina-datalandia/data`), así que la API y el tablero funcionan sin descargar nada. Necesitas Python 3.10 o superior.

```bash
cd lumina-datalandia
pip install fastapi uvicorn duckdb websockets pyarrow pandas
python3 -m uvicorn src.api.main:app --port 8080    # API y tablero en http://localhost:8080 (documentación en /docs)
```

Claves de demostración: `X-API-Key: demo-lumina` (operador) y `demo-publica` (público).

Para repetir todo el proceso desde cero con los datos reales (descarga, lotes, tiempo real, calidad y pruebas, unos 8 minutos) hacen falta además Java 17 y unos 3 GB de disco: `pip install -r requirements.txt` y luego `./run_all.sh`. Para verlo en Google Cloud Shell, sin instalar nada, está `gcp/cloudshell_demo.sh`. Los detalles están en el [README de `lumina-datalandia/`](lumina-datalandia/README.md).

> **Alcance:** el prototipo se ejecuta en un equipo local con los cuatro conjuntos de datos reales, y la API con el tablero también se desplegaron en Cloud Run. Las plantillas de `lumina-datalandia/gcp` para Terraform, Dataflow, Composer y BigQuery no se han comprobado en una cuenta real de Google Cloud.

## 🔎 Datos de referencia

Los datos son reales y públicos: NYC TLC Trip Record Data (viajes), Uber Movement (tiempos de referencia), Array of Things (sensores) y el censo del INE de Chile (población). Como vienen de ciudades distintas, se asignan a los 8 condados de DataLandia con una tabla de equivalencias declarada, y así se pueden cruzar.

## 👥 Equipo (Grupo 6)

- Anggie Bravo
- Heidi Guevara
