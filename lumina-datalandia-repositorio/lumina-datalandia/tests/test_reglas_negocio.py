"""Pruebas de las reglas de negocio sobre los datos procesados y la API."""
import duckdb
import pytest
from fastapi.testclient import TestClient

from src.api.main import app
from src.common import config as C

G = str(C.GOLD)
cli = TestClient(app)
OP = {"X-API-Key": "demo-lumina"}


def uno(sql):
    return duckdb.connect().execute(sql).fetchone()[0]


def test_ocho_condados_y_poblacion_del_caso():
    assert uno(f"SELECT count(*) FROM read_parquet('{G}/dim_condado/*.parquet')") == 8
    assert abs(uno(f"SELECT sum(poblacion) FROM read_parquet('{G}/dim_condado/*.parquet')") - 9_000_000) <= 1000


def test_costo_de_conducir_es_el_de_aaa_2024():
    # AAA 2024: 0,82 USD por milla -> 0,5095 USD por km
    assert C.COSTO_AUTO_USD_KM == pytest.approx(0.82 / 1.609344, abs=1e-4)


def test_ningun_viaje_fuera_de_las_reglas_de_calidad():
    malos = uno(f"""SELECT count(*) FROM read_parquet('{G}/fact_viaje/**/*.parquet')
                    WHERE duracion_min NOT BETWEEN 1 AND 180 OR distancia_km NOT BETWEEN 0.2 AND 160
                       OR velocidad_kmh NOT BETWEEN 1 AND 120 OR costo_usuario_usd <= 0""")
    assert malos == 0


def test_franja_punta_solo_en_dias_habiles():
    assert uno(f"""SELECT count(*) FROM read_parquet('{G}/fact_viaje/**/*.parquet')
                   WHERE franja_id IN (1, 2) AND dayofweek(pickup_ts) IN (0, 6)""") == 0


def test_stream_no_guarda_datos_personales_en_claro():
    cols = {r[0] for r in duckdb.connect().execute(
        f"DESCRIBE SELECT * FROM read_parquet('{C.SILVER}/solicitudes_stream/*.parquet')").fetchall()}
    assert "rider_id" not in cols and "telefono" not in cols and "rider_token" in cols


def test_api_exige_clave_y_respeta_roles():
    assert cli.get("/v1/condados").status_code == 401
    assert cli.get("/v1/mantenimiento/alertas", headers={"X-API-Key": "demo-publica"}).status_code == 403
    assert cli.get("/v1/mantenimiento/alertas", headers=OP).status_code == 200


def test_api_devuelve_kpi_de_los_ocho_condados():
    r = cli.get("/v1/kpi/operativo?fecha=2024-01-10", headers=OP).json()
    assert len(r) == 8 and all(x["viajes"] > 0 for x in r)
