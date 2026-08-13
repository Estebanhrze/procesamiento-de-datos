# Arquitectura y operación

## Flujo de un evento

1. El simulador mantiene un estado por sensor para que las mediciones cambien gradualmente.
2. Publica JSON en `iot-sensors-raw`, usando `sensor_id` como clave.
3. Spark conserva el registro original en Bronze.
4. Spark aplica un esquema, valida rangos, interpreta el tiempo del evento y elimina duplicados.
5. Los registros inválidos se publican en `iot-sensors-invalid`; los válidos se guardan como Parquet en Silver.
6. Los valores que superan los umbrales se publican en `iot-sensors-alerts`.
7. Spark calcula métricas por ventanas de un minuto, actualizadas cada treinta segundos.
8. Las métricas se conservan en Gold y se publican en `iot-sensors-metrics` para el dashboard.

## Semántica temporal

Las agregaciones utilizan `timestamp`, el tiempo generado por el sensor, no la hora de llegada a Kafka. El watermark limita cuánto tiempo mantiene Spark el estado para datos tardíos. Un evento posterior a ese límite puede no actualizar una ventana ya cerrada.

## Recuperación

Kafka conserva los eventos de entrada y Spark registra offsets y estado en `/checkpoints/iot`. Al reiniciar, cada consulta recupera su checkpoint. No se deben borrar ni compartir checkpoints mientras exista una consulta asociada.

La salida Parquet de streaming y sus checkpoints permiten recuperar el progreso. La escritura Gold mediante `foreachBatch` incorpora `batch_id`; si se adapta a otro destino, este identificador debe usarse para que la escritura sea idempotente.

## Archivos pequeños

Los micro-lotes producen múltiples archivos Parquet. En una ejecución prolongada debe añadirse una tarea programada que compacte particiones antiguas. No conviene reducir demasiado `STREAM_TRIGGER`, pues aumenta el número de archivos.

## Evolución a producción

La demostración prioriza facilidad de ejecución. Una instalación productiva debería incluir:

- Tres o más brokers Kafka y factor de replicación acorde con la tolerancia requerida.
- Múltiples workers Spark, límites de recursos y un gestor de clúster como Kubernetes o YARN.
- HDFS con NameNode en alta disponibilidad, varios DataNodes y replicación mayor que uno.
- Autenticación, autorización, cifrado en tránsito y gestión centralizada de secretos.
- Registro de esquemas para Avro o Protobuf.
- Métricas de consumer lag, latencia, fallos de micro-lotes, capacidad de HDFS y archivos pequeños.
- Política de retención, respaldo y recuperación probada.
- Una capa de consulta o serving para analítica histórica interactiva.

## Pruebas de aceptación sugeridas

1. Confirmar que el contador del productor aumenta.
2. Verificar archivos en Bronze y Silver.
3. Confirmar que los mensajes inválidos aparecen en su tópico.
4. Aumentar temporalmente el umbral de eventos inválidos y observar el comportamiento.
5. Detener `spark-streaming`, mantener el productor activo y reiniciar Spark; comprobar que procesa el atraso.
6. Confirmar que Gold y el dashboard presentan métricas por ubicación.
7. Aumentar `EVENTS_PER_SECOND` y observar el throughput y el lag.

