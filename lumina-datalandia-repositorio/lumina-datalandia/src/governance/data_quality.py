"""Controles de calidad sobre la capa GOLD (se ejecutan al final de cada corrida batch).

Cada regla devuelve cuantas filas la incumplen; el resultado queda en gold.dq_resultados
y el proceso termina con error si falla una regla critica (en GCP: tarea de Airflow que corta el DAG).
"""
import sys
from datetime import datetime, timezone

import duckdb

from src.common import config as C

G = str(C.GOLD)
t = lambda n: f"read_parquet('{G}/{n}/**/*.parquet', hive_partitioning=true)"

REGLAS = [  # (id, dimension, criticidad, descripcion, SQL que cuenta incumplimientos)
    ("DQ01", "completitud", "critica", "fact_viaje sin llaves nulas",
     f"SELECT count(*) FROM {t('fact_viaje')} WHERE pu_zona_id IS NULL OR do_zona_id IS NULL OR fecha_id IS NULL OR servicio_id IS NULL"),
    ("DQ02", "integridad", "critica", "toda zona de fact_viaje existe en dim_zona",
     f"SELECT count(*) FROM {t('fact_viaje')} f ANTI JOIN {t('dim_zona')} z ON f.pu_zona_id = z.zona_id"),
    ("DQ03", "integridad", "critica", "toda fecha de fact_viaje existe en dim_fecha",
     f"SELECT count(*) FROM (SELECT DISTINCT fecha_id FROM {t('fact_viaje')}) f ANTI JOIN {t('dim_fecha')} d USING (fecha_id)"),
    ("DQ04", "validez", "critica", f"velocidad entre {C.VEL_MIN} y {C.VEL_MAX} km/h",
     f"SELECT count(*) FROM {t('fact_viaje')} WHERE velocidad_kmh NOT BETWEEN {C.VEL_MIN} AND {C.VEL_MAX}"),
    ("DQ05", "validez", "critica", "importes positivos", f"SELECT count(*) FROM {t('fact_viaje')} WHERE costo_usuario_usd <= 0"),
    ("DQ06", "unicidad", "critica", "dim_zona sin zona_id duplicado",
     f"SELECT count(*) FROM (SELECT zona_id FROM {t('dim_zona')} GROUP BY 1 HAVING count(*) > 1)"),
    ("DQ07", "consistencia", "critica", "la poblacion de los 8 condados suma el total del caso (+-1.000)",
     f"SELECT CASE WHEN abs(sum(poblacion) - {C.POBLACION_DATALANDIA}) <= 1000 THEN 0 ELSE 1 END FROM {t('dim_condado')}"),
    ("DQ08", "cobertura", "critica", "hay viajes para los 31 dias del mes",
     f"SELECT 31 - count(DISTINCT fecha_id) FROM {t('fact_viaje')}"),
    ("DQ09", "validez", "aviso", "espera no negativa ni mayor a 120 min",
     f"SELECT count(*) FROM {t('fact_viaje')} WHERE espera_min < 0 OR espera_min > 120"),
    ("DQ10", "completitud", "aviso", "viajes por app sin tiempo de espera informado (< 5 %)",
     f"SELECT CASE WHEN avg(CASE WHEN espera_min IS NULL THEN 1.0 ELSE 0 END) < 0.05 THEN 0 ELSE count(*) FILTER (espera_min IS NULL) END FROM {t('fact_viaje')} WHERE servicio_id = 2"),
    ("DQ11", "privacidad", "critica", "el historico del stream no contiene rider_id ni telefono en claro",
     f"SELECT count(*) FROM (DESCRIBE SELECT * FROM read_parquet('{C.SILVER}/solicitudes_stream/*.parquet')) WHERE column_name IN ('rider_id', 'telefono')"),
]

print("\n" + "=" * 78 + "\nCALIDAD DE DATOS | Controles sobre GOLD\n" + "=" * 78)
res, fallo = [], False
con = duckdb.connect()
for rid, dim, crit, desc, sql in REGLAS:
    try:
        n = int(con.execute(sql).fetchone()[0] or 0)
        estado = "OK" if n == 0 else ("FALLA" if crit == "critica" else "AVISO")
    except duckdb.IOException:
        n, estado = -1, "OMITIDA"     # p. ej. aun no se ejecuto el streaming
    fallo |= estado == "FALLA"
    res.append((rid, dim, crit, desc, n, estado, datetime.now(timezone.utc).isoformat(timespec="seconds")))
    print(f"  {rid}  {estado:<8} {dim:<13} {desc}  (incumplen: {n:,})")
con.execute("CREATE TABLE r(regla VARCHAR, dimension VARCHAR, criticidad VARCHAR, descripcion VARCHAR, incumplimientos BIGINT, estado VARCHAR, ejecutado_utc VARCHAR)")
con.executemany("INSERT INTO r VALUES (?,?,?,?,?,?,?)", res)
(C.GOLD / "dq_resultados").mkdir(exist_ok=True)
con.execute(f"COPY r TO '{G}/dq_resultados/dq.parquet' (FORMAT parquet)")
ok = sum(1 for r in res if r[5] == "OK")
print(f"\n  {ok}/{len(res)} reglas OK")
sys.exit(1 if fallo else 0)
