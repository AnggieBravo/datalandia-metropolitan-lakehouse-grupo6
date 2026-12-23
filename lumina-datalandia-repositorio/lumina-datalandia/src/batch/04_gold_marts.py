"""GOLD 2: marts de negocio para las 4 verticales (aqui se cruzan las 4 fuentes)."""
from pyspark.sql import Window, functions as F

from src.common import config as C
from src.common.spark import banner, get_spark

spark = get_spark("lumina-04-gold-marts")
G = str(C.GOLD)
fv = spark.read.parquet(f"{G}/fact_viaje")
dc = F.broadcast(spark.read.parquet(f"{G}/dim_condado"))
nombres = dc.select("condado_id", "condado")


def save(df, name):
    df.write.mode("overwrite").parquet(f"{G}/{name}")
    print(f"  gold.{name:<26} {spark.read.parquet(f'{G}/{name}').count():>10,} filas", flush=True)


KPI = [
    F.count("*").alias("viajes"),
    F.round(F.avg("espera_min"), 2).alias("espera_prom_min"),
    F.round(F.percentile_approx("espera_min", 0.9), 2).alias("espera_p90_min"),
    F.round(F.avg("duracion_min"), 2).alias("duracion_prom_min"),
    F.round(F.avg("distancia_km"), 2).alias("distancia_prom_km"),
    F.round(F.sum("distancia_km") / (F.sum("duracion_min") / 60), 2).alias("velocidad_kmh"),
    F.round(F.sum("costo_usuario_usd") / F.sum("distancia_km"), 3).alias("ingreso_por_km_usd"),
    F.round(F.sum("pago_conductor_usd") / F.sum(F.when(F.col("pago_conductor_usd").isNotNull(), F.col("distancia_km"))), 3)
     .alias("costo_operacion_km_usd"),
    F.round(F.avg(F.col("compartido_solicitado").cast("int")) * 100, 2).alias("pct_compartido_solicitado"),
    F.round(F.avg(F.col("compartido_emparejado").cast("int")) * 100, 2).alias("pct_compartido_emparejado"),
    F.round(F.avg(F.col("accesible_solicitado").cast("int")) * 100, 3).alias("pct_accesible_solicitado"),
]

banner("MART 1 | Informes operativos: KPI diario por condado y servicio")
kpi = (fv.groupBy("fecha", F.col("pu_condado_id").alias("condado_id"), "servicio_id").agg(*KPI).join(nombres, "condado_id"))
save(kpi, "mart_kpi_diario_condado")

banner("MART 2 | Lumina vs. conducir: velocidad y costo por km por condado y franja")
lva = (fv.groupBy(F.col("pu_condado_id").alias("condado_id"), "franja_id", "servicio_id").agg(*KPI)
       .join(nombres, "condado_id")
       .join(F.broadcast(spark.read.parquet(f"{G}/dim_franja").select("franja_id", "franja")), "franja_id")
       .withColumn("costo_auto_km_usd", F.lit(C.COSTO_AUTO_USD_KM))
       .withColumn("velocidad_caso_kmh", F.lit(C.VELOCIDAD_PUNTA_CASO_KMH))
       # cuantas personas deben compartir el vehiculo para que cada una pague menos que conducir
       .withColumn("ocupacion_equilibrio_tarifa", F.round(F.col("ingreso_por_km_usd") / C.COSTO_AUTO_USD_KM, 2))
       .withColumn("ocupacion_equilibrio_costo", F.round(F.col("costo_operacion_km_usd") / C.COSTO_AUTO_USD_KM, 2)))
save(lva, "mart_lumina_vs_auto")
(lva.filter("servicio_id = 2").groupBy("franja").agg(
    F.sum("viajes").alias("viajes"),
    F.round(F.sum(F.col("velocidad_kmh") * F.col("viajes")) / F.sum("viajes"), 1).alias("velocidad_kmh"),
    F.round(F.sum(F.col("ingreso_por_km_usd") * F.col("viajes")) / F.sum("viajes"), 2).alias("tarifa_km_usd"),
    F.round(F.sum(F.col("costo_operacion_km_usd") * F.col("viajes")) / F.sum("viajes"), 2).alias("costo_op_km_usd"))
 .withColumn("auto_km_usd", F.lit(C.COSTO_AUTO_USD_KM)).orderBy("franja").show(truncate=False))

banner("MART 3 | Condado 360: movilidad (TLC) + demografia (INE) + tiempos de referencia (Uber) + sensores (AoT)")
c360 = (fv.filter("servicio_id = 2").groupBy(F.col("pu_condado_id").alias("condado_id")).agg(*KPI)
        .join(dc, "condado_id")
        .withColumn("viajes_dia_por_1000_hab", F.round(F.col("viajes") / 31 / F.col("poblacion") * 1000, 2))
        .select("condado_id", "condado", "provincia_ine", "poblacion", "pct_65_mas", "viajes", "viajes_dia_por_1000_hab",
                "espera_prom_min", "espera_p90_min", "velocidad_kmh", "ingreso_por_km_usd", "pct_compartido_solicitado",
                "pct_accesible_solicitado", "ref_tiempo_al_centro_min", "ref_indice_planificacion",
                "sensores_infraestructura"))
save(c360, "mart_condado_360")
c360.orderBy("condado_id").show(truncate=False)

banner("MART 4 | Mantenimiento proactivo: alertas de sensores priorizadas por demanda")
th = spark.read.parquet(f"{G}/fact_telemetria_hora")
ds = F.broadcast(spark.read.parquet(f"{G}/dim_sensor").select("node_id", "vsn", "activo_oart", "condado"))
alertas = None
for m in ["temperatura_c", "humedad_pct", "presion_hpa", "sonido_raw"]:
    w = Window.partitionBy("node_id")
    a = (th.withColumn("media", F.avg(m).over(w)).withColumn("desv", F.stddev(m).over(w))
           .withColumn("z", (F.col(m) - F.col("media")) / F.col("desv")).filter(F.abs("z") > 3)
           .select("node_id", "condado_id", "fecha", "hora", F.lit("ANOMALIA").alias("tipo"), F.lit(m).alias("metrica"),
                   F.col(m).alias("valor"), F.round("z", 2).alias("z_score")))
    alertas = a if alertas is None else alertas.unionByName(a)
# Sensor sin senal: horas esperadas (entre la primera y la ultima lectura global) que no llegaron
lim = th.agg(F.min(F.to_timestamp(F.concat_ws(" ", "fecha", F.lpad("hora", 2, "0")), "yyyy-MM-dd HH")).alias("a"),
             F.max(F.to_timestamp(F.concat_ws(" ", "fecha", F.lpad("hora", 2, "0")), "yyyy-MM-dd HH")).alias("b"))
grid = (lim.select(F.explode(F.sequence("a", "b", F.expr("INTERVAL 1 HOUR"))).alias("t"))
        .crossJoin(th.select("node_id", "condado_id").distinct())
        .withColumn("fecha", F.to_date("t")).withColumn("hora", F.hour("t")))
sin = (grid.join(th, ["node_id", "fecha", "hora"], "left_anti")
       .select("node_id", "condado_id", "fecha", "hora", F.lit("SIN_SENAL").alias("tipo"), F.lit(None).cast("string").alias("metrica"),
               F.lit(None).cast("double").alias("valor"), F.lit(None).cast("double").alias("z_score")))
nulas = (th.filter("pct_lecturas_nulas > 20")
         .select("node_id", "condado_id", "fecha", "hora", F.lit("CALIDAD_BAJA").alias("tipo"),
                 F.lit("pct_lecturas_nulas").alias("metrica"), F.col("pct_lecturas_nulas").alias("valor"),
                 F.lit(None).cast("double").alias("z_score")))
dem = fv.groupBy(F.col("pu_condado_id").alias("condado_id"), "fecha", "hora").agg(F.count("*").alias("viajes_en_la_hora"))
p75 = dem.groupBy("condado_id").agg(F.percentile_approx("viajes_en_la_hora", 0.75).alias("p75"))
pdm = (alertas.unionByName(sin).unionByName(nulas)
       .join(dem, ["condado_id", "fecha", "hora"], "left").join(p75, "condado_id", "left").join(ds, "node_id")
       .withColumn("prioridad", F.when((F.col("tipo") == "SIN_SENAL") & (F.col("viajes_en_la_hora") >= F.col("p75")), "ALTA")
                                 .when((F.col("tipo") == "SIN_SENAL") | (F.col("viajes_en_la_hora") >= F.col("p75")), "MEDIA")
                                 .otherwise("BAJA"))
       .drop("p75"))
save(pdm, "mart_pdm_alertas")
pdm.groupBy("tipo", "prioridad").count().orderBy("tipo", "prioridad").show()
spark.stop()
