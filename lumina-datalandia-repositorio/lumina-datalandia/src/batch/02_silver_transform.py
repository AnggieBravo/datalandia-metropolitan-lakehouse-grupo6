"""SILVER: limpieza, tipado, enriquecimiento y llaves comunes entre fuentes.

Llaves de cruce:  zona_id / condado_id (espacio)  +  fecha / hora (tiempo).
Los registros que no pasan las reglas de calidad van a cuarentena con su motivo.
"""
from pyspark.sql import Window, functions as F

from src.common import config as C
from src.common.spark import banner, get_spark

spark = get_spark("lumina-02-silver")
B, S, Q = str(C.BRONZE), str(C.SILVER), str(C.QUARANTINE)


def save(df, name, partition=None):
    w = df.write.mode("overwrite")
    if partition:
        w = w.partitionBy(partition)
    w.parquet(f"{S}/{name}")
    n = spark.read.parquet(f"{S}/{name}").count()
    print(f"  silver.{name:<20} {n:>12,} filas", flush=True)
    return n


banner("SILVER 1/6 | Condados y zonas (dimension espacial comun)")
condados = spark.createDataFrame(
    [(i, n, p, o) for i, n, _, p, o in C.CONDADOS],
    "condado_id int, condado string, provincia_ine string, orden_lejania int")
reglas = spark.createDataFrame(
    [(i, b, sz, m) for i, _, rs, _, _ in C.CONDADOS for b, sz, m in rs],
    "condado_id int, r_borough string, r_service_zone string, r_mitad string")
cent = (spark.read.parquet(f"{B}/tlc_zonas_centroides").groupBy(F.col("LocationID").alias("zona_id"))
        .agg(F.avg("x_centro").alias("x_centro"), F.avg("y_centro").alias("y_centro")))
z = (spark.read.parquet(f"{B}/tlc_zonas")
     .select(F.col("LocationID").cast("int").alias("zona_id"), F.col("Zone").alias("zona"),
             F.col("Borough").alias("borough"), F.col("service_zone"))
     .join(cent, "zona_id", "left"))
mediana = F.percentile_approx("x_centro", 0.5).over(Window.partitionBy("borough", "service_zone"))
z = z.withColumn("mitad", F.when(F.col("x_centro") > mediana, "E").otherwise("O"))
zonas = (z.join(F.broadcast(reglas),
                (z.borough == reglas.r_borough)
                & (reglas.r_service_zone.isNull() | (z.service_zone == reglas.r_service_zone))
                & (reglas.r_mitad.isNull() | (z.mitad == reglas.r_mitad)), "left")
          .join(F.broadcast(condados.select("condado_id", "condado")), "condado_id", "left")
          .select("zona_id", "zona", "borough", "service_zone", "x_centro", "y_centro", "condado_id", "condado"))
save(zonas, "zonas")
zonas.groupBy("condado_id", "condado").count().orderBy("condado_id").show(truncate=False)
zb = F.broadcast(zonas.select("zona_id", "condado_id"))


def con_reglas(df, total_col):
    """Etiqueta cada viaje con el primer motivo de rechazo (o NULL si es valido)."""
    return df.withColumn(
        "motivo_rechazo",
        F.when(~F.col("pickup_ts").between(f"{C.MES}-01", f"{C.MES}-31 23:59:59"), "fecha_fuera_de_periodo")
         .when(F.col("pu_condado_id").isNull() | F.col("do_condado_id").isNull(), "zona_desconocida")
         .when(F.col("duracion_min").isNull() | ~F.col("duracion_min").between(C.DUR_MIN, C.DUR_MAX), "duracion_invalida")
         .when(F.col("distancia_km").isNull() | ~F.col("distancia_km").between(C.KM_MIN, C.KM_MAX), "distancia_invalida")
         .when(~F.col("velocidad_kmh").between(C.VEL_MIN, C.VEL_MAX), "velocidad_imposible")
         .when(F.col(total_col).isNull() | (F.col(total_col) <= 0), "importe_invalido"))


def enriquecer(df):
    df = (df.join(zb.withColumnRenamed("zona_id", "pu_zona_id").withColumnRenamed("condado_id", "pu_condado_id"), "pu_zona_id", "left")
            .join(zb.withColumnRenamed("zona_id", "do_zona_id").withColumnRenamed("condado_id", "do_condado_id"), "do_zona_id", "left"))
    return (df.withColumn("velocidad_kmh", F.col("distancia_km") / (F.col("duracion_min") / 60))
              .withColumn("fecha", F.to_date("pickup_ts"))
              .withColumn("hora", F.hour("pickup_ts")))


def separar(df, name, total_col):
    df = con_reglas(df, total_col).cache()
    total = df.count()
    df.filter("motivo_rechazo is not null").write.mode("overwrite").parquet(f"{Q}/{name}")
    ok = save(df.filter("motivo_rechazo is null").drop("motivo_rechazo"), name, "fecha")
    print(f"  calidad {name}: {total:,} leidos | {ok:,} validos ({ok/total:.2%}) | {total-ok:,} a cuarentena")
    df.filter("motivo_rechazo is not null").groupBy("motivo_rechazo").count().orderBy(F.desc("count")).show(truncate=False)
    df.unpersist()


banner("SILVER 2/6 | Viajes de taxi (TLC yellow)")
y = spark.read.parquet(f"{B}/tlc_yellow")
for c in ["tpep_pickup_datetime", "tpep_dropoff_datetime"]:   # TIMESTAMP_NTZ -> TIMESTAMP (UTC de sesion)
    y = y.withColumn(c, F.col(c).cast("timestamp"))
taxi = enriquecer(y.select(
    F.col("tpep_pickup_datetime").alias("pickup_ts"), F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
    F.col("PULocationID").alias("pu_zona_id"), F.col("DOLocationID").alias("do_zona_id"),
    F.col("passenger_count").cast("int").alias("pasajeros"),
    (F.col("trip_distance") * C.MILLA_KM).alias("distancia_km"),
    ((F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long")) / 60).alias("duracion_min"),
    F.col("fare_amount").alias("tarifa_base_usd"), F.col("tip_amount").alias("propina_usd"),
    (F.col("total_amount") - F.col("tip_amount")).alias("costo_usuario_usd"),
    F.col("payment_type").cast("int").alias("tipo_pago_id")))
separar(taxi, "viajes_taxi", "costo_usuario_usd")

banner("SILVER 3/6 | Viajes por aplicacion bajo demanda (TLC high-volume FHV)")
h = spark.read.parquet(f"{B}/tlc_fhvhv")
for c in ["request_datetime", "on_scene_datetime", "pickup_datetime", "dropoff_datetime"]:
    h = h.withColumn(c, F.col(c).cast("timestamp"))
app = enriquecer(h.select(
    F.col("request_datetime").alias("solicitud_ts"), F.col("on_scene_datetime").alias("llegada_vehiculo_ts"),
    F.col("pickup_datetime").alias("pickup_ts"), F.col("dropoff_datetime").alias("dropoff_ts"),
    F.col("PULocationID").alias("pu_zona_id"), F.col("DOLocationID").alias("do_zona_id"),
    (F.col("trip_miles") * C.MILLA_KM).alias("distancia_km"), (F.col("trip_time") / 60).alias("duracion_min"),
    F.col("base_passenger_fare").alias("tarifa_base_usd"), F.col("tips").alias("propina_usd"),
    (F.col("base_passenger_fare") + F.col("tolls") + F.col("bcf") + F.col("sales_tax")
     + F.col("congestion_surcharge") + F.col("airport_fee")).alias("costo_usuario_usd"),
    F.col("driver_pay").alias("pago_conductor_usd"),
    (F.col("shared_request_flag") == "Y").alias("compartido_solicitado"),
    (F.col("shared_match_flag") == "Y").alias("compartido_emparejado"),
    (F.col("wav_request_flag") == "Y").alias("accesible_solicitado"),
    (F.col("wav_match_flag") == "Y").alias("accesible_asignado"),
    F.col("hvfhs_license_num").alias("operador_id")))
# espera = desde que el usuario pide hasta que el vehiculo llega (solo si ambos existen y es razonable)
espera = (F.col("llegada_vehiculo_ts").cast("long") - F.col("solicitud_ts").cast("long")) / 60
app = app.withColumn("espera_min", F.when(espera.between(0, 120), espera))
separar(app, "viajes_app", "costo_usuario_usd")

banner("SILVER 4/6 | Telemetria de sensores urbanos (Array of Things)")
nodos = (spark.read.parquet(f"{B}/aot_nodos")
         .select("node_id", "vsn", "address", F.col("lat").cast("double"), F.col("lon").cast("double")))
activos = spark.read.parquet(f"{B}/aot_lecturas").select("node_id").distinct()
# Cruce espacial simulado: los nodos con datos se reparten entre los 8 condados ordenados por latitud.
w = Window.orderBy("lat")
sensores = (nodos.join(activos, "node_id")
            .withColumn("condado_id", F.ntile(8).over(w))
            .join(F.broadcast(condados.select("condado_id", "condado")), "condado_id")
            .withColumn("activo_oart", F.concat(F.lit("Estacion OART "), F.col("vsn"))))
save(sensores, "sensores")

METRICAS = {  # (sensor, parameter) -> (metrica, columna con el valor)
    ("tsys01", "temperature"): ("temperatura_c", "value_hrf"),
    ("htu21d", "humidity"): ("humedad_pct", "value_hrf"),
    ("bmp180", "pressure"): ("presion_hpa", "value_hrf"),
    ("spv1840lr5h_b", "intensity"): ("sonido_raw", "value_raw"),
}
l = spark.read.parquet(f"{B}/aot_lecturas")
cond = None
for (s, p), (m, col) in METRICAS.items():
    c = (F.col("sensor") == s) & (F.col("parameter") == p)
    cond = F.when(c, F.struct(F.lit(m).alias("metrica"), F.col(col).alias("valor_txt"))) if cond is None \
        else cond.when(c, F.struct(F.lit(m).alias("metrica"), F.col(col).alias("valor_txt")))
tel = (l.withColumn("m", cond).filter("m is not null")
        .withColumn("ts_origen", F.to_timestamp("timestamp", "yyyy/MM/dd HH:mm:ss"))
        # alineacion temporal: las lecturas son de enero 2018; se desplazan 6 anios para cruzarlas con los viajes de enero 2024
        .withColumn("ts", F.col("ts_origen") + F.expr("INTERVAL 6 YEARS"))
        .select("node_id", "ts_origen", "ts", F.col("m.metrica").alias("metrica"),
                F.col("m.valor_txt").cast("double").alias("valor"),
                (F.col("m.valor_txt").isNull() | (F.col("m.valor_txt") == "NA")).alias("lectura_nula"))
        .withColumn("fecha", F.to_date("ts")).withColumn("hora", F.hour("ts")))
save(tel, "telemetria", "fecha")

banner("SILVER 5/6 | Demografia (INE Censo 2024) asignada a condados")
ine = (spark.read.parquet(f"{B}/ine_censo2024_comuna").filter("sexo = 'Total Comuna'")
       .groupBy("provincia").agg(*[F.sum(F.col(c).cast("long")).alias(c)
                                    for c in ["poblacion", "pob_0_14", "pob_15_64", "pob_65_mas"]]))
demo = condados.join(ine, condados.provincia_ine == ine.provincia).drop("provincia")
factor = C.POBLACION_DATALANDIA / demo.agg(F.sum("poblacion")).first()[0]
demo = (demo.withColumnRenamed("poblacion", "poblacion_ine")
            .withColumn("factor_escala", F.lit(round(factor, 4)))
            .withColumn("poblacion", F.round(F.col("poblacion_ine") * factor).cast("long"))
            .withColumn("pct_65_mas", F.round(F.col("pob_65_mas") / F.col("poblacion_ine") * 100, 2))
            .withColumn("pct_0_14", F.round(F.col("pob_0_14") / F.col("poblacion_ine") * 100, 2))
            .select("condado_id", "condado", "provincia_ine", "poblacion_ine", "factor_escala", "poblacion",
                    "pct_0_14", "pct_65_mas"))
save(demo, "demografia")
demo.orderBy("condado_id").show(truncate=False)

banner("SILVER 6/6 | Tiempos de referencia origen-destino (Uber Movement)")
u = spark.read.parquet(f"{B}/uber_travel_times")
ref = (u.select(F.col("Origin Movement ID").cast("int").alias("origen_id"),
                F.col("Destination Movement ID").cast("int").alias("destino_id"),
                F.col("Destination Display Name").alias("destino"),
                F.col("Mean Travel Time (Seconds)").cast("double").alias("t_medio_seg"),
                F.col("Range - Lower Bound Travel Time (Seconds)").cast("double").alias("t_min_seg"),
                F.col("Range - Upper Bound Travel Time (Seconds)").cast("double").alias("t_max_seg"))
        .filter("t_medio_seg > 0 and origen_id <> destino_id")
        .withColumn("indice_planificacion", F.round(F.col("t_max_seg") / F.col("t_medio_seg"), 3))
        .withColumn("variabilidad", F.round((F.col("t_max_seg") - F.col("t_min_seg")) / F.col("t_medio_seg"), 3))
        # Cruce simulado: destinos ordenados por tiempo desde la estacion -> 8 anillos -> condados por lejania al centro
        .withColumn("orden_lejania", F.ntile(8).over(Window.orderBy("t_medio_seg")))
        .join(F.broadcast(condados.select("orden_lejania", "condado_id")), "orden_lejania"))
save(ref, "ref_tiempos_od")
spark.stop()
