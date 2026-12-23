"""BRONZE: copia fiel de cada fuente en Parquet + metadatos de ingesta.

No se limpia nada aqui. Cada tabla lleva _fuente, _archivo y _ingesta_ts para
poder auditar y reprocesar (linaje).
"""
import pandas as pd
from pyspark.sql import functions as F

from src.common.config import BRONZE, RAW
from src.common.spark import banner, get_spark

spark = get_spark("lumina-01-bronze")


def land(df, name, fuente, partition=None):
    df = (df.withColumn("_fuente", F.lit(fuente))
            .withColumn("_archivo", F.input_file_name())
            .withColumn("_ingesta_ts", F.current_timestamp()))
    w = df.write.mode("overwrite")
    if partition:
        w = w.partitionBy(partition)
    w.parquet(str(BRONZE / name))
    n = spark.read.parquet(str(BRONZE / name)).count()
    print(f"  bronze.{name:<22} {n:>12,} filas   <- {fuente}", flush=True)


banner("BRONZE | Ingesta batch de las 4 fuentes")

land(spark.read.parquet(str(RAW / "yellow_2024-01.parquet")), "tlc_yellow", "NYC TLC yellow")
land(spark.read.parquet(str(RAW / "fhvhv_2024-01.parquet")), "tlc_fhvhv", "NYC TLC high-volume FHV")
land(spark.read.option("header", True).csv(str(RAW / "taxi_zone_lookup.csv")), "tlc_zonas", "NYC TLC zone lookup")
# Centroides de las zonas (shapefile oficial TLC, coordenadas EPSG:2263 en pies)
import io, zipfile, shapefile  # pyshp
zf = zipfile.ZipFile(RAW / "taxi_zones.zip")
r = shapefile.Reader(**{k: io.BytesIO(zf.read(f"taxi_zones/taxi_zones.{k}")) if f"taxi_zones/taxi_zones.{k}" in zf.namelist()
                        else io.BytesIO(zf.read(f"taxi_zones.{k}")) for k in ("shp", "shx", "dbf")})
campos = [f[0] for f in r.fields[1:]]
cent = []
for sr in r.shapeRecords():
    x0, y0, x1, y1 = sr.shape.bbox
    cent.append((int(dict(zip(campos, sr.record))["LocationID"]), float((x0 + x1) / 2), float((y0 + y1) / 2)))
land(spark.createDataFrame(cent, "LocationID int, x_centro double, y_centro double"),
     "tlc_zonas_centroides", "NYC TLC taxi_zones.shp")

land(spark.read.option("header", True).option("escape", '"').csv(str(RAW / "Travel_Times.csv")),
     "uber_travel_times", "Uber Movement SF (Kaggle)")
land(spark.read.option("header", True).csv(str(RAW / "aot_nodes.csv")), "aot_nodos", "Array of Things nodes")
land(spark.read.option("header", True).csv(str(RAW / "aot_sensors.csv")), "aot_sensores", "Array of Things sensors")

aot = (spark.read.option("header", True).csv(str(RAW / "aot_data_sample.csv"))
       .withColumn("fecha", F.to_date(F.substring("timestamp", 1, 10), "yyyy/MM/dd")))
land(aot, "aot_lecturas", "Array of Things data", partition="fecha")

# INE: los tabulados vienen en Excel con 3 filas de titulo.
ine = pd.read_excel(RAW / "ine_D2.xlsx", sheet_name="2", header=3)
ine.columns = ["cod_region", "region", "cod_provincia", "provincia", "cod_comuna", "comuna", "sexo",
               "poblacion", "pob_0_14", "pob_15_64", "pob_65_mas", "indice_envejecimiento"]
ine = ine.dropna(subset=["comuna"])
filas = [tuple(None if pd.isna(v) else str(v) for v in r) for r in ine.itertuples(index=False)]
land(spark.createDataFrame(filas, ", ".join(f"{c} string" for c in ine.columns)),
     "ine_censo2024_comuna", "INE Censo 2024 (D2)")

spark.stop()
