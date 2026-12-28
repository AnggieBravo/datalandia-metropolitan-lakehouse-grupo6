"""Simulador de solicitudes de viaje en vivo (hace el papel del Front-End + Pub/Sub).

Reproduce solicitudes REALES del 10-ene-2024 (17:00-17:30, hora punta) en tiempo acelerado:
cada minuto real se publica como un archivo JSON en el buzon `landing/solicitudes`.
Los datos personales (rider_id, telefono) son SINTETICOS: TLC no publica datos de pasajeros;
se agregan solo para demostrar el enmascaramiento en el pipeline.
Tambien inyecta eventos defectuosos y eventos tardios para probar la tolerancia a fallos.
"""
import argparse
import hashlib
import json
import time

import duckdb

from src.common import config as C

ap = argparse.ArgumentParser()
ap.add_argument("--desde", default="2024-01-10 17:00:00")
ap.add_argument("--minutos", type=int, default=30)
ap.add_argument("--pausa", type=float, default=1.5, help="segundos reales por cada minuto reproducido")
a = ap.parse_args()

out = C.LANDING / "solicitudes"
out.mkdir(parents=True, exist_ok=True)
# Si no esta el SILVER completo (por ejemplo en Cloud Shell o Cloud Run, donde el repositorio
# ya trae el extracto de la hora punta), se usa ese extracto en lugar de los viajes de todo el mes.
PREP = C.DATA / "prep" / "solicitudes_punta.parquet"
FUENTE = (f"read_parquet('{C.SILVER}/viajes_app/fecha=2024-01-10/*.parquet')"
          if (C.SILVER / "viajes_app").exists() else f"read_parquet('{PREP}')")
rows = duckdb.sql(f"""
    SELECT solicitud_ts, pu_zona_id, do_zona_id, round(distancia_km, 2) km,
           accesible_solicitado, compartido_solicitado
    FROM {FUENTE}
    WHERE solicitud_ts >= TIMESTAMP '{a.desde}'
      AND solicitud_ts <  TIMESTAMP '{a.desde}' + INTERVAL {a.minutos} MINUTE
    ORDER BY solicitud_ts""").fetchall()
print(f"[productor] {len(rows):,} solicitudes reales a reproducir en {a.minutos} minutos simulados", flush=True)

por_minuto = {}
for i, (ts, pu, do, km, wav, sh) in enumerate(rows):
    h = hashlib.md5(f"{ts}{pu}{do}{i}".encode()).hexdigest()
    ev = {"event_id": h[:16], "event_ts": ts.strftime("%Y-%m-%dT%H:%M:%S"),
          "rider_id": f"R-{int(h[:8], 16) % 900000 + 100000}",          # sintetico
          "telefono": f"+56 9 {int(h[8:12], 16) % 9000 + 1000} {int(h[12:16], 16) % 9000 + 1000}",  # sintetico
          "pu_zona_id": pu, "do_zona_id": do, "km_estimado": km,
          "accesible": bool(wav), "compartido": bool(sh)}
    por_minuto.setdefault(ts.strftime("%H:%M"), []).append(ev)

for n, (minuto, evs) in enumerate(sorted(por_minuto.items())):
    lineas = [json.dumps(e) for e in evs]
    if n == 10:   # 3 mensajes corruptos (JSON roto, zona inexistente, sin fecha)
        lineas += ['{"event_id": "roto-001", "event_ts": ', json.dumps({**evs[0], "event_id": "zona-999", "pu_zona_id": 999}),
                   json.dumps({**evs[0], "event_id": "sin-fecha", "event_ts": None})]
    if n == 15:   # 5 eventos que llegan 12 minutos tarde (fuera de la marca de agua)
        for e in evs[:5]:
            tarde = dict(e, event_id="tarde-" + e["event_id"][:6])
            hh, mm = map(int, minuto.split(":"))
            tarde["event_ts"] = f"2024-01-10T{hh:02d}:{mm - 12:02d}:30"
            lineas.append(json.dumps(tarde))
    tmp = out / f".tmp_{minuto.replace(':', '')}.json"
    tmp.write_text("\n".join(lineas) + "\n")
    tmp.rename(out / f"solicitudes_{minuto.replace(':', '')}.json")   # escritura atomica
    print(f"[productor] {minuto}  -> {len(lineas):>4} eventos publicados", flush=True)
    time.sleep(a.pausa)
print("[productor] fin de la reproduccion", flush=True)
