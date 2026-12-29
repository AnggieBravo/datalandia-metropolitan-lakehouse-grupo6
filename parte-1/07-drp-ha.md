# 7. Plan de recuperación y alta disponibilidad (DRP/HA)

La plataforma tolera la caída de un nodo o de una zona sin perder datos, y se recupera de la caída de una región con una segunda región activa. La región principal es us-central1, con tres zonas, y la de respaldo es us-east1. Pub/Sub y el lago guardan la verdad; el resto se reconstruye a partir de ellos.

## Objetivos de recuperación (objetivos de diseño propios)

| Tipo de carga | RTO (tiempo para recuperar) | RPO (datos que se pueden perder) |
| --- | --- | --- |
| Tiempo real | 5 minutos o menos | Cerca de 0 |
| Batch y analítica | 4 horas o menos | 15 minutos o menos |

## Qué pasa con cada componente

| Componente | Caída de nodo o zona (HA) | Caída de región (DR) |
| --- | --- | --- |
| Pub/Sub | Servicio global y redundante entre zonas; sigue recibiendo | No requiere acción; retiene 7 días |
| Dataflow | Reemplaza workers y reinicia desde su punto de control sin duplicar eventos | Una copia del estado (snapshot) cada 15 minutos permite relanzar el pipeline en la región de respaldo |
| Bigtable | Réplica entre zonas dentro del clúster | Segundo clúster en la región de respaldo, con conmutación automática |
| Cloud Storage | Almacenamiento redundante entre zonas | Bucket de doble región con replicación continua y versionado |
| BigQuery | Almacenamiento redundante entre zonas | Conjunto de datos multirregión (US) |
| Cloud Run (API) | Varias zonas con balanceador global | Segunda instancia activa en la región de respaldo |
| Cloud Composer | Entorno de alta resiliencia | Se vuelve a crear con Terraform; los flujos están en el repositorio |

## Si falla un sensor de la red OART

1. **Detección:** Dataflow marca el sensor como degradado tras 3 intervalos sin lectura.
2. **Decisión en tiempo real:** usa el horario programado y los sensores vecinos; el viajero recibe ruta con una marca de menor confianza.
3. **Mantenimiento:** el evento crea una alerta de revisión en el vertical de mantenimiento proactivo.
4. **Datos:** los huecos quedan marcados en la capa plata y los modelos los excluyen.

## Otras fallas previstas

- Mensajes inválidos: van a cuarentena con su motivo, y los que Pub/Sub no logra entregar tras 5 intentos pasan a una cola de mensajes muertos.
- Error humano o datos corruptos: el bucket tiene versionado y BigQuery permite consultar el estado de hace hasta 7 días.
- Proveedor de tráfico caído: se usan las velocidades históricas por zona y franja horaria.

## Pruebas y costo del DR

Ejercicio trimestral (apagar una zona) y simulacro semestral de cambio de región. El costo de la réplica de Bigtable ya está en los USD 3.624 mensuales; el resto de la región de respaldo se activa solo cuando hace falta. Falta estimar el sobrecosto del almacenamiento de doble región.
