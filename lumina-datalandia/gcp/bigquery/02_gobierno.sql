-- Gobierno de datos en BigQuery / Dataplex. Plantilla NO ejecutada en un proyecto real.

-- 1) ACCESO POR ROL (minimo privilegio): grupos, no personas
GRANT `roles/bigquery.dataViewer` ON SCHEMA lumina_gold TO 'group:analistas@lumina.example';
GRANT `roles/bigquery.dataEditor` ON SCHEMA lumina_gold TO 'serviceAccount:lumina-pipelines@PROYECTO.iam.gserviceaccount.com';
-- la capa silver (con identificadores tokenizados) solo para ingenieria de datos
GRANT `roles/bigquery.dataViewer` ON SCHEMA lumina_silver TO 'group:ingenieria-datos@lumina.example';

-- 2) ENMASCARAMIENTO DINAMICO por columna (etiquetas de politica del catalogo)
--    taxonomia "lumina-sensibilidad": pii_directa > pii_indirecta > interno > publico
ALTER TABLE lumina_silver.solicitudes_stream
  ALTER COLUMN rider_token SET OPTIONS (policy_tags = ['projects/PROYECTO/locations/us/taxonomies/TAX/policyTags/pii_indirecta']);
ALTER TABLE lumina_silver.solicitudes_stream
  ALTER COLUMN telefono_mask SET OPTIONS (policy_tags = ['projects/PROYECTO/locations/us/taxonomies/TAX/policyTags/pii_directa']);
--    regla de enmascarado asociada a la etiqueta: analistas ven SHA-256, soporte ve los ultimos 4, el resto NULL
--    (se crea con: bq mk --data_policy ... --data_masking_policy=predefined_expression:SHA256)

-- 3) SEGURIDAD POR FILA: cada operador de condado ve solo su jurisdiccion (herencia de las 12 agencias)
CREATE OR REPLACE ROW ACCESS POLICY rls_condado_central ON lumina_gold.fact_viaje
  GRANT TO ('group:operadores-central@lumina.example') FILTER USING (pu_condado_id = 1);
CREATE OR REPLACE ROW ACCESS POLICY rls_autoridad ON lumina_gold.fact_viaje
  GRANT TO ('group:autoridad-lumina@lumina.example') FILTER USING (TRUE);

-- 4) VISTA AUTORIZADA para terceros / datos abiertos: agregada y con k-anonimato (no se publican celdas con < 10 viajes)
CREATE OR REPLACE VIEW lumina_gobierno.v_abierta_demanda_hora AS
SELECT fecha, hora, pu_condado_id AS condado_id, COUNT(*) AS viajes, ROUND(AVG(espera_min), 1) AS espera_prom_min
FROM lumina_gold.fact_viaje
GROUP BY fecha, hora, condado_id
HAVING COUNT(*) >= 10;

-- 5) RETENCION: detalle de viajes 3 anios (particiones expiran solas); eventos crudos del stream 90 dias
ALTER TABLE lumina_silver.solicitudes_stream SET OPTIONS (partition_expiration_days = 90);

-- 6) AUDITORIA: quien consulto datos sensibles en los ultimos 7 dias
SELECT user_email, COUNT(*) AS consultas, SUM(total_bytes_billed) / POW(1024, 3) AS gib_facturados
FROM `region-us`.INFORMATION_SCHEMA.JOBS
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND EXISTS (SELECT 1 FROM UNNEST(referenced_tables) t WHERE t.dataset_id = 'lumina_silver')
GROUP BY user_email ORDER BY consultas DESC;
