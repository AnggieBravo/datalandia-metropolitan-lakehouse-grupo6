# Parte 1 · Diseño de la arquitectura

Informe del Grupo 6 sobre la plataforma de datos de **DataLandia Metropolitan — Lumina Smart Mobility**.

**En una frase:** un Lakehouse sobre Google Cloud que recibe unos 2.100 mensajes por segundo (12.800 en un desfile), decide en tiempo real, planifica el día siguiente y cuesta unos USD 3.600 al mes, es decir, USD 0,00017 por viaje.

## Cómo leerlo

Para una lectura rápida de 10 minutos: el documento 3 (diagrama), el 6 (costos) y el 9 (conclusiones). El resto explica cada decisión.

| Documento | Qué encontrarás |
| --- | --- |
| [01-contexto-y-supuestos.md](01-contexto-y-supuestos.md) | Las cuatro necesidades de Lumina y los supuestos de volumen |
| [02-fuentes-e-integracion.md](02-fuentes-e-integracion.md) | De dónde vienen los datos y cómo se cruzan |
| [03-arquitectura-end-to-end.md](03-arquitectura-end-to-end.md) | Diagrama de la arquitectura, capa por capa |
| [04-ingesta-y-storage.md](04-ingesta-y-storage.md) | Cómo entran los datos y dónde se guardan |
| [05-stack-y-escalabilidad.md](05-stack-y-escalabilidad.md) | Tecnologías elegidas y cómo resisten los picos de demanda |
| [06-costos.md](06-costos.md) | Costo mensual y costo por viaje |
| [07-drp-ha.md](07-drp-ha.md) | Qué pasa si algo falla y cómo se recupera |
| [08-procesamiento-modelado-gobierno.md](08-procesamiento-modelado-gobierno.md) | Cómo se procesan, modelan y gobiernan los datos |
| [09-regiones-interoperabilidad-conclusiones.md](09-regiones-interoperabilidad-conclusiones.md) | Cómo crecer a otras regiones, integraciones y conclusiones |
| [del-diseno-al-prototipo.md](del-diseno-al-prototipo.md) | Cómo se corresponde este diseño con el prototipo que construimos |
