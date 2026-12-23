"""Capa de exposicion: API REST + WebSocket sobre los datos procesados (GOLD y tabla de servicio).

En GCP corre en Cloud Run detras de API Gateway; aqui se levanta con uvicorn.
El Front-End elegido en la otra RFP consume: REST para consultas y WebSocket para la demanda en vivo.
"""
import asyncio
import os
import sqlite3
from pathlib import Path

import duckdb
from fastapi import Depends, FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from src.common import config as C

app = FastAPI(title="Lumina Data API", version="1.0.0",
              description="Datos procesados de la plataforma Lumina (DataLandia) para aplicaciones consumidoras.")
G = str(C.GOLD)
DB = C.SERVING / "tiempo_real.sqlite"
CLAVES = {os.environ.get("LUMINA_API_KEY", "demo-lumina"): "operador",
          os.environ.get("LUMINA_API_KEY_PUBLICA", "demo-publica"): "publico"}


def rol(x_api_key: str = Header(default="")):
    if x_api_key not in CLAVES:
        raise HTTPException(401, "Falta el encabezado X-API-Key o no es valido")
    return CLAVES[x_api_key]


def solo_operador(r: str = Depends(rol)):
    if r != "operador":
        raise HTTPException(403, "Este recurso es solo para el rol operador")
    return r


def q(sql: str, params=()):
    cur = duckdb.connect().execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def t(n):
    return f"read_parquet('{G}/{n}/**/*.parquet')"


@app.get("/health", tags=["sistema"])
def health():
    return {"estado": "ok", "gold_disponible": (C.GOLD / "mart_kpi_diario_condado").exists(),
            "tiempo_real_disponible": DB.exists()}


@app.get("/v1/condados", tags=["referencia"])
def condados(_=Depends(rol)):
    """Los 8 condados con poblacion y estructura de edad (INE), tiempos de referencia (Uber) y sensores (AoT)."""
    return q(f"SELECT * FROM {t('mart_condado_360')} ORDER BY condado_id")


@app.get("/v1/kpi/operativo", tags=["informes operativos"])
def kpi_operativo(fecha: str = Query("2024-01-10", description="AAAA-MM-DD"), servicio_id: int = 2, _=Depends(rol)):
    """Tiempos de espera y viaje, velocidad, ingreso por km y uso compartido por condado para un dia."""
    return q(f"""SELECT condado, viajes, espera_prom_min, espera_p90_min, duracion_prom_min, velocidad_kmh,
                        ingreso_por_km_usd, pct_compartido_solicitado, pct_accesible_solicitado
                 FROM {t('mart_kpi_diario_condado')} WHERE fecha = CAST(? AS DATE) AND servicio_id = ? ORDER BY viajes DESC""",
             (fecha, servicio_id))


@app.get("/v1/kpi/serie", tags=["informes operativos"])
def kpi_serie(servicio_id: int = 2, _=Depends(rol)):
    """Serie diaria del mes para todo DataLandia."""
    return q(f"""SELECT fecha, sum(viajes) viajes, round(sum(espera_prom_min*viajes)/sum(viajes),2) espera_prom_min,
                        round(sum(velocidad_kmh*viajes)/sum(viajes),2) velocidad_kmh
                 FROM {t('mart_kpi_diario_condado')} WHERE servicio_id = ? GROUP BY fecha ORDER BY fecha""", (servicio_id,))


@app.get("/v1/kpi/lumina-vs-auto", tags=["informes operativos"])
def lumina_vs_auto(_=Depends(rol)):
    """Velocidad y costo por km frente a conducir un auto propio, por franja horaria."""
    return q(f"""SELECT franja, sum(viajes) viajes,
                        round(sum(velocidad_kmh*viajes)/sum(viajes),1) velocidad_kmh, any_value(velocidad_caso_kmh) velocidad_caso_kmh,
                        round(sum(ingreso_por_km_usd*viajes)/sum(viajes),2) tarifa_km_usd,
                        round(sum(costo_operacion_km_usd*viajes)/sum(viajes),2) costo_operacion_km_usd,
                        any_value(costo_auto_km_usd) costo_auto_km_usd,
                        round(sum(ocupacion_equilibrio_costo*viajes)/sum(viajes),1) ocupacion_equilibrio
                 FROM {t('mart_lumina_vs_auto')} WHERE servicio_id = 2 GROUP BY franja ORDER BY franja""")


@app.get("/v1/plan/diario", tags=["plan diario de recursos"])
def plan_diario(condado_id: int | None = None, _=Depends(rol)):
    """Demanda prevista y vehiculos requeridos por hora para el dia siguiente."""
    filtro = "WHERE condado_id = ?" if condado_id else ""
    return q(f"""SELECT fecha_plan, hora, round(sum(demanda_pred)) demanda_prevista, sum(vehiculos_hora_requeridos) vehiculos_requeridos
                 FROM {t('mart_plan_diario')} {filtro} GROUP BY 1, 2 ORDER BY hora""", (condado_id,) if condado_id else ())


@app.get("/v1/mantenimiento/alertas", tags=["mantenimiento proactivo"])
def alertas(prioridad: str | None = None, limite: int = Query(50, le=500), _=Depends(solo_operador)):
    """Alertas de sensores de infraestructura priorizadas por la demanda del condado (solo operadores)."""
    filtro = "WHERE prioridad = ?" if prioridad else ""
    return q(f"""SELECT fecha, hora, activo_oart, condado, tipo, metrica, valor, z_score, viajes_en_la_hora, prioridad
                 FROM {t('mart_pdm_alertas')} {filtro}
                 ORDER BY CASE prioridad WHEN 'ALTA' THEN 1 WHEN 'MEDIA' THEN 2 ELSE 3 END, viajes_en_la_hora DESC LIMIT {int(limite)}""",
             (prioridad,) if prioridad else ())


def _tiempo_real(ventanas: int = 1):
    if not DB.exists():
        return []
    con = sqlite3.connect(DB); con.row_factory = sqlite3.Row
    rows = con.execute("""SELECT ventana, condado_id, condado, solicitudes, accesibles, compartidos, km_prom FROM rt_demanda_condado
        WHERE ventana IN (SELECT DISTINCT ventana FROM rt_demanda_condado ORDER BY ventana DESC LIMIT ?)
        ORDER BY ventana, solicitudes DESC""", (ventanas,)).fetchall()
    con.close()
    return [dict(r) for r in rows]


@app.get("/v1/tiempo-real/demanda", tags=["decisiones en tiempo real"])
def tiempo_real(ventanas: int = Query(1, ge=1, le=60), _=Depends(rol)):
    """Solicitudes por condado en las ultimas ventanas de 1 minuto (alimentado por el pipeline de streaming)."""
    return _tiempo_real(ventanas)


@app.websocket("/ws/demanda")
async def ws_demanda(ws: WebSocket):
    """Empuja la ultima ventana cada 2 segundos al Front-End (mapa en vivo / despacho)."""
    if ws.query_params.get("api_key") not in CLAVES:
        await ws.close(code=4401); return
    await ws.accept()
    try:
        while True:
            await ws.send_json(_tiempo_real(1))
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        pass


@app.get("/", include_in_schema=False)
def tablero():
    return FileResponse(Path(__file__).resolve().parents[2] / "dashboard" / "index.html")
