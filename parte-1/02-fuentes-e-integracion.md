# 2. Fuentes de datos e integración multifuente

Las fuentes se cruzan por tres claves comunes: celda geográfica **H3** (que se agrupa en zona y condado), **ventana de tiempo** y **entidad** (vehículo, viaje, estación). Cada fuente entra por su carril, streaming o batch, y todas se normalizan a un esquema canónico antes de mezclarse.

## Inventario y clasificación

| Fuente | Tipo | Modo de ingesta | Cadencia (supuesto) | Clave de cruce |
| --- | --- | --- | --- | --- |
| GPS de flota (buses, minivans, bicicletas) | Streaming | HTTPS hacia Pub/Sub | Cada 5 s por vehículo | vehicle_id, H3, tiempo |
| App del viajero (solicitudes, ubicación, accesibilidad) | Streaming | API en Cloud Run hacia Pub/Sub | Cada 10 s en viaje activo | trip_id, user_id seudónimo, H3 |
| Horarios y carga de trenes OART | Streaming | Conector hacia Pub/Sub | Cada 30 s por tren | station_id, train_id, tiempo |
| Sensores de infraestructura | Streaming | HTTPS hacia Pub/Sub | Cada 10 a 60 s | sensor_id, H3, tiempo |
| Tráfico y mapas en vivo | Streaming (API) | Trabajo en Cloud Run hacia Pub/Sub | Cada 1 min por zona | H3, tiempo |
| Pagos y cobros del viaje | Transaccional | Datastream (captura de cambios) | Por evento | trip_id |
| Flota, conductores y personal | Transaccional | Datastream (captura de cambios) | Por cambio | vehicle_id, driver_id |
| Eventos planificados | Batch | Cloud Composer hacia Cloud Storage | Diaria | H3, fecha |
| Históricos de viajes (referencia NYC TLC) | Batch | Cloud Composer hacia Cloud Storage | Carga inicial y mensual | H3, hora, tipo de viaje |
| Tiempos entre zonas (referencia Uber Movement) | Batch | Cloud Composer hacia Cloud Storage | Carga única y trimestral | zona origen, zona destino |
| Demografía (referencia censo de Chile, INE) | Batch | Cloud Composer hacia Cloud Storage | Carga única y anual | zona censal, H3 |

NYC TLC, Uber Movement, Array of Things y el censo del INE son los datasets que sugiere el caso. Se usan como sustitutos de datos reales de DataLandia para simular y validar los pipelines.

## Estrategia de integración

1. **Esquema canónico.** Todo evento se registra con `event_time`, `h3_cell`, `entity_id` y `source_id`. Pub/Sub rechaza al publicar los mensajes que no respetan el esquema, y Dataflow aparta a cuarentena, con su motivo, los que fallan las reglas de negocio.
2. **Enriquecimiento en streaming.** Dataflow mantiene en memoria las tablas de referencia pequeñas (zona, condado, demografía, evento planificado cercano) y las une a cada evento en vuelo.
3. **Cruce batch por zona y hora.** Spark une las tablas históricas por zona, condado y franja horaria, por ejemplo para calcular el costo por km de Lumina frente a un viaje personal de la referencia TLC. Como las fuentes vienen de ciudades distintas, el cruce usa una tabla de equivalencias declarada: cada zona, nodo o destino de la referencia se asigna a un condado de DataLandia.
4. **Tiempo de evento, no de llegada.** Dataflow usa marcas de agua de 5 minutos para tolerar datos tardíos. Lo que llega después corrige el lago en el batch nocturno.
5. **Privacidad desde el origen.** El identificador del pasajero se convierte en un código irreversible (SHA-256 con una sal secreta) y del teléfono solo se conservan los últimos cuatro dígitos, antes de escribir nada en disco. La ubicación exacta se reduce a celda H3 antes de la capa analítica.
