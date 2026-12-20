# 8. Examen · Plan de recuperación y alta disponibilidad (DRP/HA)

La plataforma tolera la caída de un nodo o de una zona sin perder datos, y se recupera de la caída de una región en menos de 1 hora con un clúster de reserva. Kafka y el lago guardan la verdad; el resto se reconstruye a partir de ellos.

## Objetivos de recuperación (objetivos de diseño propios)

| Componente | Caída de nodo o zona (HA) | Caída de región (DR) |
| --- | --- | --- |
| Kafka | RPO 0 con `acks=all` y 3 réplicas en 3 zonas; RTO de segundos | RPO hasta 1 min con MirrorMaker 2; RTO 1 h |
| Flink | RPO 0 desde el último checkpoint (cada 1 min); RTO unos 2 min | Se levanta en la región de reserva; RTO 1 h |
| Valkey | Réplica en otra zona; RTO de minutos | Se reconstruye leyendo Kafka; RTO 1 h |
| PostGIS | Réplica sincrónica en otra zona; RPO 0, RTO menor a 5 min | Restauración desde copias del registro de transacciones; RPO hasta 5 min |
| Lakehouse | Almacenamiento redundante entre zonas | Bucket dual-region con replicación asincrónica |
| API y WebSockets | Sin estado, 3 zonas; RTO menor a 1 min | Balanceador global hacia la región de reserva |

## Si falla un sensor de la red OART

1. **Detección:** Flink marca el sensor como degradado tras 3 intervalos sin lectura.
2. **Decisión en tiempo real:** usa el horario programado y los sensores vecinos; el viajero recibe ruta con una marca de menor confianza.
3. **Mantenimiento:** el evento crea una orden de revisión en el vertical de mantenimiento proactivo.
4. **Datos:** los huecos quedan marcados en la capa plata y los modelos los excluyen.

## Otras fallas previstas

- Mensajes inválidos: van a un tópico de cola muerta.
- Error humano o datos corruptos: Iceberg permite volver a una instantánea anterior; el bucket tiene versionado.
- Proveedor de tráfico caído: se usan las velocidades históricas por zona y franja horaria.

## Pruebas y costo del DR

Ejercicio trimestral (apagar un pod y una zona) y simulacro semestral de cambio de región. La reserva en otra región añade unos USD 1.400 al mes (cerca de 17%), no incluidos en los USD 8.343.
