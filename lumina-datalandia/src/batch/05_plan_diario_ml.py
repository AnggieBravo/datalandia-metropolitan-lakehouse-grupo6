"""GOLD 3: plan diario de recursos. Predice la demanda por zona y hora del dia siguiente.

Compara una linea base estacional (promedio del mismo dia de semana y hora) contra un
modelo Gradient Boosted Trees de Spark ML, con validacion sobre la ultima semana del mes.
"""
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Window, functions as F

from src.common import config as C
from src.common.spark import banner, get_spark

spark = get_spark("lumina-05-plan-diario")
G = str(C.GOLD)
DIA_PLAN = "2024-02-01"
CORTE = "2024-01-25"   # desde aqui es validacion

banner("PLAN DIARIO | Serie de demanda por zona y hora (viajes por aplicacion)")
fv = spark.read.parquet(f"{G}/fact_viaje").filter("servicio_id = 2")
dem = fv.groupBy(F.col("pu_zona_id").alias("zona_id"), "fecha", "hora").agg(
    F.count("*").alias("demanda"), F.avg("duracion_min").alias("dur"), F.avg("espera_min").alias("esp"))
zonas = dem.select("zona_id").distinct()
horas = spark.sql(f"SELECT explode(sequence(timestamp'{C.MES}-01 00:00:00', timestamp'{DIA_PLAN} 23:00:00', interval 1 hour)) t")
serie = (zonas.crossJoin(horas).withColumn("fecha", F.to_date("t")).withColumn("hora", F.hour("t"))
         .join(dem.select("zona_id", "fecha", "hora", "demanda"), ["zona_id", "fecha", "hora"], "left")
         .withColumn("demanda", F.when(F.col("fecha") < DIA_PLAN, F.coalesce("demanda", F.lit(0)))))
w = Window.partitionBy("zona_id").orderBy("t")
serie = (serie.withColumn("lag_1d", F.lag("demanda", 24).over(w)).withColumn("lag_7d", F.lag("demanda", 168).over(w))
         .withColumn("lag_14d", F.lag("demanda", 336).over(w))
         .withColumn("dow", F.dayofweek("fecha")).withColumn("finde", F.col("dow").isin(1, 7).cast("int")))
base = (serie.filter(F.col("fecha") < CORTE).groupBy("zona_id", "dow", "hora")
        .agg(F.avg("demanda").alias("media_dow_hora")))
serie = (serie.join(base, ["zona_id", "dow", "hora"], "left").fillna(0, ["media_dow_hora"])
         # el modelo aprende la correccion sobre "lo que paso hace 7 dias" (residuo), usando solo datos del pasado
         .withColumn("residuo", F.col("demanda") - F.col("lag_7d")).cache())
print(f"  serie: {serie.count():,} filas zona-hora | {zonas.count()} zonas")

feats = ["hora", "dow", "finde", "lag_1d", "lag_7d", "lag_14d"]
va = VectorAssembler(inputCols=feats, outputCol="x")
train = va.transform(serie.filter((F.col("fecha") >= "2024-01-15") & (F.col("fecha") < CORTE)))
test = va.transform(serie.filter((F.col("fecha") >= CORTE) & (F.col("fecha") < DIA_PLAN)))
modelo = GBTRegressor(featuresCol="x", labelCol="residuo", maxIter=60, maxDepth=6, stepSize=0.1, seed=7).fit(train)
pred = modelo.transform(test).withColumn("pred_gbt", F.greatest(F.col("lag_7d") + F.col("prediction"), F.lit(0.0)))

banner("PLAN DIARIO | Validacion (25 al 31 de enero)")
ev = RegressionEvaluator(labelCol="demanda", metricName="mae")
tot = pred.agg(F.sum("demanda")).first()[0]
filas = []
for nombre, col in [("Linea base estacional", "media_dow_hora"), ("GBT sobre rezagos (Spark ML)", "pred_gbt")]:
    mae = ev.setPredictionCol(col).evaluate(pred)
    wape = pred.agg(F.sum(F.abs(F.col("demanda") - F.col(col)))).first()[0] / tot
    filas.append((nombre, round(mae, 3), round(wape * 100, 2)))
met = spark.createDataFrame(filas, "modelo string, mae_viajes_hora double, wape_pct double")
met.show(truncate=False)
met.write.mode("overwrite").parquet(f"{G}/mart_plan_diario_metricas")
usar_gbt = filas[1][2] < filas[0][2]
print(f"  modelo elegido para el plan: {filas[1][0] if usar_gbt else filas[0][0]} (menor error en validacion)")

banner(f"PLAN DIARIO | Plan de recursos para {DIA_PLAN}")
medias = dem.groupBy("zona_id").agg(F.avg("dur").alias("dur"), F.avg("esp").alias("esp"))
plan = (modelo.transform(va.transform(serie.filter(F.col("fecha") == DIA_PLAN)))
        .withColumn("demanda_pred", F.round(F.greatest(F.col("lag_7d") + F.col("prediction"), F.lit(0.0)) if usar_gbt
                                            else F.col("media_dow_hora"), 1))
        .join(medias, "zona_id")
        # vehiculos necesarios en la hora = viajes x (duracion + espera) / 60
        .withColumn("vehiculos_hora_requeridos", F.ceil(F.col("demanda_pred") * (F.col("dur") + F.coalesce("esp", F.lit(0))) / 60))
        .join(F.broadcast(spark.read.parquet(f"{G}/dim_zona").select("zona_id", "zona", "condado_id", "condado")), "zona_id")
        .select(F.lit(DIA_PLAN).cast("date").alias("fecha_plan"), "condado_id", "condado", "zona_id", "zona", "hora",
                "demanda_pred", "vehiculos_hora_requeridos"))
plan.write.mode("overwrite").parquet(f"{G}/mart_plan_diario")
print(f"  gold.mart_plan_diario {plan.count():,} filas")
(plan.groupBy("condado").agg(F.round(F.sum("demanda_pred")).cast("long").alias("viajes_previstos"),
                             F.max("vehiculos_hora_requeridos").alias("pico_vehiculos_en_una_zona"))
 .orderBy(F.desc("viajes_previstos")).show(truncate=False))
spark.stop()
