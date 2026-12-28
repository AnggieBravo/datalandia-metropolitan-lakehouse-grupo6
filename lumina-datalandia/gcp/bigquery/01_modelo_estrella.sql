-- Modelo dimensional de Lumina en BigQuery (mismo esquema que la capa GOLD local).
-- Plantilla NO ejecutada en un proyecto real.
CREATE SCHEMA IF NOT EXISTS lumina_gold OPTIONS (location = 'US');

CREATE TABLE IF NOT EXISTS lumina_gold.dim_fecha (
  fecha_id INT64 NOT NULL, fecha DATE, dia_semana INT64, nombre_dia STRING,
  es_fin_de_semana BOOL, es_feriado BOOL, semana INT64, PRIMARY KEY (fecha_id) NOT ENFORCED);

CREATE TABLE IF NOT EXISTS lumina_gold.dim_franja (
  franja_id INT64 NOT NULL, franja STRING, descripcion STRING, PRIMARY KEY (franja_id) NOT ENFORCED);

CREATE TABLE IF NOT EXISTS lumina_gold.dim_servicio (
  servicio_id INT64 NOT NULL, servicio STRING, fuente STRING, descripcion STRING, PRIMARY KEY (servicio_id) NOT ENFORCED);

CREATE TABLE IF NOT EXISTS lumina_gold.dim_condado (
  condado_id INT64 NOT NULL, condado STRING, provincia_ine STRING, poblacion_ine INT64, factor_escala FLOAT64,
  poblacion INT64, pct_0_14 FLOAT64, pct_65_mas FLOAT64, ref_tiempo_al_centro_min FLOAT64,
  ref_indice_planificacion FLOAT64, ref_variabilidad FLOAT64, sensores_infraestructura INT64,
  PRIMARY KEY (condado_id) NOT ENFORCED);

CREATE TABLE IF NOT EXISTS lumina_gold.dim_zona (
  zona_id INT64 NOT NULL, zona STRING, borough STRING, service_zone STRING, x_centro FLOAT64, y_centro FLOAT64,
  condado_id INT64, condado STRING, PRIMARY KEY (zona_id) NOT ENFORCED,
  FOREIGN KEY (condado_id) REFERENCES lumina_gold.dim_condado (condado_id) NOT ENFORCED);

CREATE TABLE IF NOT EXISTS lumina_gold.dim_sensor (
  node_id STRING NOT NULL, vsn STRING, address STRING, lat FLOAT64, lon FLOAT64, condado_id INT64, condado STRING,
  activo_oart STRING, PRIMARY KEY (node_id) NOT ENFORCED);

-- Hecho principal: particionado por dia (poda de particiones = menos bytes leidos = menor costo)
-- y agrupado por las columnas de filtro mas usadas.
CREATE TABLE IF NOT EXISTS lumina_gold.fact_viaje (
  fecha DATE NOT NULL, fecha_id INT64, hora INT64, pickup_ts TIMESTAMP, franja_id INT64, servicio_id INT64,
  pu_zona_id INT64, do_zona_id INT64, pu_condado_id INT64, do_condado_id INT64,
  distancia_km FLOAT64, duracion_min FLOAT64, velocidad_kmh FLOAT64, espera_min FLOAT64,
  costo_usuario_usd NUMERIC, costo_usuario_km FLOAT64, propina_usd NUMERIC, pago_conductor_usd NUMERIC, pasajeros INT64,
  compartido_solicitado BOOL, compartido_emparejado BOOL, accesible_solicitado BOOL, accesible_asignado BOOL,
  FOREIGN KEY (fecha_id) REFERENCES lumina_gold.dim_fecha (fecha_id) NOT ENFORCED,
  FOREIGN KEY (pu_zona_id) REFERENCES lumina_gold.dim_zona (zona_id) NOT ENFORCED,
  FOREIGN KEY (servicio_id) REFERENCES lumina_gold.dim_servicio (servicio_id) NOT ENFORCED)
PARTITION BY fecha
CLUSTER BY pu_condado_id, servicio_id, franja_id
OPTIONS (require_partition_filter = TRUE, partition_expiration_days = 1095);

CREATE TABLE IF NOT EXISTS lumina_gold.fact_telemetria_hora (
  node_id STRING, fecha DATE, hora INT64, condado_id INT64, temperatura_c FLOAT64, humedad_pct FLOAT64,
  presion_hpa FLOAT64, sonido_raw FLOAT64, lecturas INT64, pct_lecturas_nulas FLOAT64)
PARTITION BY fecha CLUSTER BY node_id;

-- Informe OLAP ya resuelto: se recalcula solo cuando cambian los datos base (consulta barata para tableros)
CREATE MATERIALIZED VIEW IF NOT EXISTS lumina_gold.mv_kpi_diario_condado
PARTITION BY fecha CLUSTER BY condado_id AS
SELECT fecha, pu_condado_id AS condado_id, servicio_id,
       COUNT(*) AS viajes, AVG(espera_min) AS espera_prom_min, AVG(duracion_min) AS duracion_prom_min,
       SUM(distancia_km) AS km, SUM(duracion_min) / 60 AS horas, SUM(costo_usuario_usd) AS ingreso_usd,
       COUNTIF(compartido_solicitado) AS compartidos, COUNTIF(accesible_solicitado) AS accesibles
FROM lumina_gold.fact_viaje
GROUP BY fecha, condado_id, servicio_id;

-- Lumina vs. conducir (0,5095 USD/km = AAA Your Driving Costs 2024, 0,82 USD/milla)
CREATE OR REPLACE VIEW lumina_gold.v_lumina_vs_auto AS
SELECT c.condado, f.franja, SUM(v.distancia_km) / (SUM(v.duracion_min) / 60) AS velocidad_kmh,
       SUM(v.costo_usuario_usd) / SUM(v.distancia_km) AS tarifa_km_usd,
       SUM(v.pago_conductor_usd) / SUM(IF(v.pago_conductor_usd IS NOT NULL, v.distancia_km, NULL)) AS costo_operacion_km_usd,
       0.5095 AS costo_auto_km_usd
FROM lumina_gold.fact_viaje v
JOIN lumina_gold.dim_condado c ON c.condado_id = v.pu_condado_id
JOIN lumina_gold.dim_franja f USING (franja_id)
WHERE v.fecha >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY c.condado, f.franja;
