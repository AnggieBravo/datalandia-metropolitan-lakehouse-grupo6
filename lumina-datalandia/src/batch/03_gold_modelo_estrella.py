"""GOLD 1: modelo dimensional (esquema en estrella) listo para consumo analitico.

Hechos:       fact_viaje (grano: 1 viaje)   |  fact_telemetria_hora (grano: sensor x hora)
Dimensiones:  dim_fecha, dim_franja, dim_zona, dim_condado, dim_servicio, dim_sensor
"""
from pyspark.sql import functions as F

from src.common import config as C
from src.common.spark import banner, get_spark

spark = get_spark("lumina-03-gold-estrella")
S, G = str(C.SILVER), str(C.GOLD)


def save(df, name, partition=None):
    w = df.write.mode("overwrite")
    if partition:
        w = w.partitionBy(partition)
    w.parquet(f"{G}/{name}")
    print(f"  gold.{name:<22} {spark.read.parquet(f'{G}/{name}').count():>12,} filas", flush=True)


banner("GOLD | Dimensiones")
fechas = spark.sql(f"SELECT explode(sequence(to_date('{C.MES}-01'), to_date('2024-02-01'))) AS fecha")
dim_fecha = (fechas
    .withColumn("fecha_id", F.date_format("fecha", "yyyyMMdd").cast("int"))
    .withColumn("dia_semana", F.dayofweek("fecha"))            # 1=domingo ... 7=sabado
    .withColumn("nombre_dia", F.element_at(F.array(*[F.lit(d) for d in
                ["domingo", "lunes", "martes", "miercoles", "jueves", "viernes", "sabado"]]), F.col("dia_semana")))
    .withColumn("es_fin_de_semana", F.col("dia_semana").isin(1, 7))
    .withColumn("es_feriado", F.col("fecha").isin("2024-01-01", "2024-01-15"))
    .withColumn("semana", F.weekofyear("fecha")))
save(dim_fecha, "dim_fecha")

save(spark.createDataFrame([(1, "Punta AM", "07:00-09:59 dias habiles"), (2, "Punta PM", "16:00-19:59 dias habiles"),
                            (3, "Valle", "resto del dia"), (4, "Noche", "22:00-05:59")],
                           "franja_id int, franja string, descripcion string"), "dim_franja")
save(spark.createDataFrame([(1, "Taxi", "NYC TLC yellow", "Viaje individual a demanda"),
                            (2, "App bajo demanda", "NYC TLC HVFHV", "Viaje solicitado por aplicacion, puede ser compartido")],
                           "servicio_id int, servicio string, fuente string, descripcion string"), "dim_servicio")
save(spark.read.parquet(f"{S}/zonas").filter("condado_id is not null"), "dim_zona")

ref = (spark.read.parquet(f"{S}/ref_tiempos_od").groupBy("condado_id")
       .agg(F.round(F.avg("t_medio_seg") / 60, 1).alias("ref_tiempo_al_centro_min"),
            F.round(F.avg("indice_planificacion"), 3).alias("ref_indice_planificacion"),
            F.round(F.avg("variabilidad"), 3).alias("ref_variabilidad")))
sens = spark.read.parquet(f"{S}/sensores").groupBy("condado_id").agg(F.count("*").alias("sensores_infraestructura"))
dim_condado = (spark.read.parquet(f"{S}/demografia").join(ref, "condado_id", "left").join(sens, "condado_id", "left")
               .fillna(0, ["sensores_infraestructura"]))
save(dim_condado, "dim_condado")
dim_condado.orderBy("condado_id").show(truncate=False)
save(spark.read.parquet(f"{S}/sensores"), "dim_sensor")

banner("GOLD | fact_viaje (taxi + app unificados)")
habil = ~F.dayofweek("fecha").isin(1, 7)
franja = (F.when(habil & F.col("hora").between(7, 9), 1).when(habil & F.col("hora").between(16, 19), 2)
           .when((F.col("hora") >= 22) | (F.col("hora") <= 5), 4).otherwise(3))
comunes = ["fecha", "hora", "pickup_ts", "pu_zona_id", "do_zona_id", "pu_condado_id", "do_condado_id",
           "distancia_km", "duracion_min", "velocidad_kmh", "costo_usuario_usd", "propina_usd"]
taxi = (spark.read.parquet(f"{S}/viajes_taxi").select(*comunes, "pasajeros")
        .withColumn("servicio_id", F.lit(1)).withColumn("espera_min", F.lit(None).cast("double"))
        .withColumn("pago_conductor_usd", F.lit(None).cast("double"))
        .withColumn("compartido_solicitado", F.lit(False)).withColumn("compartido_emparejado", F.lit(False))
        .withColumn("accesible_solicitado", F.lit(False)).withColumn("accesible_asignado", F.lit(False)))
app = (spark.read.parquet(f"{S}/viajes_app")
       .select(*comunes, F.lit(None).cast("int").alias("pasajeros"), F.lit(2).alias("servicio_id"), "espera_min",
               "pago_conductor_usd", "compartido_solicitado", "compartido_emparejado",
               "accesible_solicitado", "accesible_asignado"))
fact = (taxi.unionByName(app)
        .withColumn("fecha_id", F.date_format("fecha", "yyyyMMdd").cast("int"))
        .withColumn("franja_id", franja)
        .withColumn("costo_usuario_km", F.col("costo_usuario_usd") / F.col("distancia_km")))
save(fact, "fact_viaje", "fecha")

banner("GOLD | fact_telemetria_hora (sensor x hora)")
t = spark.read.parquet(f"{S}/telemetria")
th = (t.groupBy("node_id", "fecha", "hora").pivot("metrica", ["temperatura_c", "humedad_pct", "presion_hpa", "sonido_raw"])
       .agg(F.round(F.avg("valor"), 3)))
q = (t.groupBy("node_id", "fecha", "hora")
      .agg(F.count("*").alias("lecturas"), F.round(F.avg(F.col("lectura_nula").cast("int")) * 100, 2).alias("pct_lecturas_nulas")))
save(th.join(q, ["node_id", "fecha", "hora"]).join(
        F.broadcast(spark.read.parquet(f"{S}/sensores").select("node_id", "condado_id")), "node_id"),
     "fact_telemetria_hora")
spark.stop()
