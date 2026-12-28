"""Configuracion central del proyecto Lumina / DataLandia.

Todo lo que es un supuesto de simulacion (nombres de condados, cruces entre
ciudades distintas) vive aqui para que sea visible y facil de cambiar.
"""
import os
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
DATA = Path(os.environ.get("LUMINA_DATA", REPO / "data"))
RAW = DATA / "raw"          # archivos tal como se descargan de la fuente
BRONZE = DATA / "bronze"    # copia fiel en Parquet + metadatos de ingesta
SILVER = DATA / "silver"    # limpio, tipado, con llaves comunes
GOLD = DATA / "gold"        # modelo estrella + marts
SERVING = DATA / "serving"  # tablas de baja latencia (streaming)
LANDING = DATA / "landing"  # buzon de eventos (simula Pub/Sub)
QUARANTINE = DATA / "quarantine"

MES = "2024-01"
MILLA_KM = 1.609344

# Referencias externas (ver docs/fuentes.md)
COSTO_AUTO_USD_MILLA = 0.82   # AAA Your Driving Costs 2024, 15.000 millas/anio
COSTO_AUTO_USD_KM = round(COSTO_AUTO_USD_MILLA / MILLA_KM, 4)
VELOCIDAD_PUNTA_CASO_KMH = 24.0  # enunciado del caso DataLandia
POBLACION_DATALANDIA = 9_000_000  # enunciado: "mas de 9 millones"

# Los 8 condados de DataLandia (nombres ficticios) y como se simulan con datos reales.
#   reglas    : (borough, service_zone, mitad) de las zonas TLC (NYC) que forman el condado.
#               mitad "O"/"E" parte el borough por la mediana de longitud del centroide de sus zonas.
#   provincia : provincia del Censo 2024 (INE Chile) que presta su estructura demografica
#   lejania   : orden de distancia al centro (1 = centro), usado para cruzar con Uber Movement
CONDADOS = [
    # id, nombre,             reglas,                                               provincia INE, lejania
    (1, "Central",           [("Manhattan", "Yellow Zone", None)],                  "Santiago",    1),
    (2, "Ribera Norte",      [("Manhattan", "Boro Zone", None)],                    "Maipo",       2),
    (3, "Bahia Este",        [("Brooklyn", None, None)],                            "Cordillera",  3),
    (4, "Llanos de Oriente", [("Queens", "Boro Zone", "O")],                        "Valparaíso",  4),
    (5, "Altos del Norte",   [("Bronx", None, None)],                               "Marga Marga", 5),
    (6, "Isla Sur",          [("Staten Island", None, None)],                       "Melipilla",   8),
    (7, "Puerto Aereo",      [("Queens", "Airports", None), ("EWR", None, None)],   "Chacabuco",   6),
    (8, "Periferia Oriente", [("Queens", "Boro Zone", "E")],                        "Talagante",   7),
]

# Reglas de calidad de viajes (silver)
DUR_MIN, DUR_MAX = 1.0, 180.0      # minutos
KM_MIN, KM_MAX = 0.2, 160.0
VEL_MIN, VEL_MAX = 1.0, 120.0      # km/h

SALT_ENV = "LUMINA_PII_SALT"       # en GCP: Secret Manager
