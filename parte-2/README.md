# Parte 2 · Pipelines, modelado y gobierno de datos

| Archivo | Qué es |
| --- | --- |
| [Entrega2_P2_Pipelines_Modelado_y_Gobierno_de_Datos.docx](Entrega2_P2_Pipelines_Modelado_y_Gobierno_de_Datos.docx) | Informe con los pipelines por lotes y en tiempo real, el modelo analítico y el gobierno de datos, con resultados de ejecución |

## Lo que cubre

- **Pipeline por lotes:** las cuatro fuentes reales pasan por tres niveles, bronce (copia fiel), plata (limpieza, enriquecimiento y cruce) y oro (modelo en estrella).
- **Pipeline en tiempo real:** valida, enmascara datos personales, cruza con las zonas y agrega en ventanas de 1 minuto, tolerando datos tardíos.
- **Modelo para analítica:** tablas de hechos y dimensiones, y resúmenes listos para el negocio.
- **Gobierno de datos:** dominios con dueño y custodio, cinco perfiles de acceso, enmascaramiento y 11 controles de calidad.

El código está en [`lumina-datalandia`](../lumina-datalandia/README.md).
