"""STREAMING (vertical 1: decisiones en tiempo real) con Spark Structured Streaming.

  buzon JSON (≈ Pub/Sub) -> validacion -> enmascarado de PII -> cruce con dim_zona (stream-static)
     ├─> silver.solicitudes_stream   (historico, sin datos personales en claro)
     ├─> cuarentena / DLQ            (mensajes rotos: nunca detienen el flujo)
     └─> ventanas de 1 min por condado con marca de agua de 5 min -> tabla de servicio (baja latencia)

Checkpoints en disco: si el proceso cae, retoma donde quedo sin duplicar (exactly-once en el sink idempotente).
"""
import argparse
import os
import sqlite3

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, IntegerType, StringType, StructField, StructType

from src.common import config as C
from src.common.spark import banner, get_spark

ap = argparse.ArgumentParser()
ap.add_argument("--duracion", type=int, default=90, help="segundos que el job permanece activo (demo)")
ap.add_argument("--archivos-por-lote", type=int, default=4, help="limite de archivos por micro-lote (contrapresion)")
a = ap.parse_args()

spark = get_spark("lumina-streaming-tiempo-real")
spark.sparkContext.setLogLevel("ERROR")
SALT = os.environ.get(C.SALT_ENV, "solo-para-demo-local")
CHK = C.DATA / "checkpoints"
DB = C.SERVING / "tiempo_real.sqlite"
C.SERVING.mkdir(parents=True, exist_ok=True)
(C.LANDING / "solicitudes").mkdir(parents=True, exist_ok=True)

schema = StructType([
    StructField("event_id", StringType()), StructField("event_ts", StringType()),
    StructField("rider_id", StringType()), StructField("telefono", StringType()),
    StructField("pu_zona_id", IntegerType()), StructField("do_zona_id", IntegerType()),
    StructField("km_estimado", DoubleType()), StructField("accesible", BooleanType()),
    StructField("compartido", BooleanType()), StructField("_corrupto", StringType())])

zonas = F.broadcast(spark.read.parquet(f"{C.GOLD}/dim_zona").select(F.col("zona_id").alias("pu_zona_id"), "condado_id", "condado"))

crudo = (spark.readStream.schema(schema).option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupto")
         .option("maxFilesPerTrigger", a.archivos_por_lote).json(str(C.LANDING / "solicitudes")))
ev = (crudo.withColumn("event_ts", F.to_timestamp("event_ts"))
      .join(zonas, "pu_zona_id", "left")
      .withColumn("motivo_rechazo", F.when(F.col("_corrupto").isNotNull(), "json_invalido")
                                     .when(F.col("event_ts").isNull(), "sin_fecha_evento")
                                     .when(F.col("condado_id").isNull(), "zona_desconocida")))
validos = (ev.filter("motivo_rechazo is null")
           # Gobierno: el identificador se tokeniza (SHA-256 con sal) y el telefono se enmascara ANTES de persistir
           .withColumn("rider_token", F.sha2(F.concat(F.lit(SALT), F.col("rider_id")), 256))
           .withColumn("telefono_mask", F.concat(F.lit("*** **** "), F.substring("telefono", -4, 4)))
           .drop("rider_id", "telefono", "_corrupto", "motivo_rechazo"))


def a_silver_y_dlq(df, batch_id):
    df.persist()
    malos = df.filter("motivo_rechazo is not null")
    n_malos, n = malos.count(), df.count()
    if n_malos:
        malos.select("event_id", "motivo_rechazo", "_corrupto", F.current_timestamp().alias("detectado_ts")) \
             .write.mode("append").parquet(str(C.QUARANTINE / "solicitudes_stream"))
    print(f"[stream] lote {batch_id:>3}: {n:>5} eventos leidos | {n - n_malos:>5} validos | {n_malos} a cuarentena", flush=True)
    df.unpersist()


def a_servicio(df, batch_id):
    filas = [(r.w.start.isoformat(sep=" "), r.condado_id, r.condado, r.solicitudes, r.accesibles, r.compartidos,
              float(r.km_prom or 0)) for r in df.collect()]
    con = sqlite3.connect(DB)
    con.execute("""CREATE TABLE IF NOT EXISTS rt_demanda_condado (
        ventana TEXT, condado_id INT, condado TEXT, solicitudes INT, accesibles INT, compartidos INT, km_prom REAL,
        actualizado TEXT DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (ventana, condado_id))""")
    # upsert idempotente: reprocesar un lote no duplica
    con.executemany("""INSERT INTO rt_demanda_condado (ventana, condado_id, condado, solicitudes, accesibles, compartidos, km_prom)
        VALUES (?,?,?,?,?,?,?) ON CONFLICT(ventana, condado_id) DO UPDATE SET solicitudes=excluded.solicitudes,
        accesibles=excluded.accesibles, compartidos=excluded.compartidos, km_prom=excluded.km_prom,
        actualizado=CURRENT_TIMESTAMP""", filas)
    con.commit(); con.close()
    if filas:
        print(f"[stream] lote {batch_id:>3}: {len(filas):>3} ventanas-condado actualizadas en la tabla de servicio "
              f"(ultima ventana {max(f[0] for f in filas)})", flush=True)


banner("STREAMING | Solicitudes en vivo -> silver + DLQ + tabla de servicio")
q1 = (ev.writeStream.foreachBatch(a_silver_y_dlq).option("checkpointLocation", str(CHK / "dlq")).trigger(processingTime="2 seconds").start())
q2 = (validos.writeStream.format("parquet").option("path", str(C.SILVER / "solicitudes_stream"))
      .option("checkpointLocation", str(CHK / "silver")).trigger(processingTime="2 seconds").start())
agg = (validos.withWatermark("event_ts", "5 minutes")
       .groupBy(F.window("event_ts", "1 minute").alias("w"), "condado_id", "condado")
       .agg(F.count("*").alias("solicitudes"), F.sum(F.col("accesible").cast("int")).alias("accesibles"),
            F.sum(F.col("compartido").cast("int")).alias("compartidos"), F.round(F.avg("km_estimado"), 2).alias("km_prom")))
q3 = (agg.writeStream.outputMode("update").foreachBatch(a_servicio)
      .option("checkpointLocation", str(CHK / "servicio")).trigger(processingTime="2 seconds").start())

q3.awaitTermination(a.duracion)
for q in (q1, q2, q3):
    q.stop()

banner("STREAMING | Resumen al detener")
s = spark.read.parquet(str(C.SILVER / "solicitudes_stream"))
print(f"  eventos validos persistidos (sin PII en claro): {s.count():,}")
s.select("event_id", "event_ts", "rider_token", "telefono_mask", "condado", "accesible").show(3, truncate=28)
try:
    d = spark.read.parquet(str(C.QUARANTINE / "solicitudes_stream"))
    print("  mensajes en cuarentena (DLQ):"); d.groupBy("motivo_rechazo").count().show()
except Exception:
    print("  sin mensajes en cuarentena")
con = sqlite3.connect(DB)
print("  tabla de servicio rt_demanda_condado (ultimas 2 ventanas):")
for r in con.execute("""SELECT ventana, condado, solicitudes, accesibles, compartidos FROM rt_demanda_condado
                        WHERE ventana IN (SELECT DISTINCT ventana FROM rt_demanda_condado ORDER BY ventana DESC LIMIT 2)
                        ORDER BY ventana DESC, solicitudes DESC"""):
    print("   ", r)
tot = con.execute("SELECT count(DISTINCT ventana), sum(solicitudes) FROM rt_demanda_condado").fetchone()
print(f"  total: {tot[0]} ventanas de 1 minuto, {tot[1]:,} solicitudes agregadas")
spark.stop()
