# Plataforma de datos IoT en tiempo real

Proyecto reproducible que integra Apache Kafka, Spark Structured Streaming y HDFS. Incluye un simulador de sensores ambientales, validación y deduplicación, métricas por ventanas, persistencia por capas y un dashboard en tiempo real.

## Arquitectura

```text
Simulador Python
      │ JSON (clave=sensor_id)
      ▼
Kafka: iot-sensors-raw
      │
      ▼
Spark Structured Streaming
      ├── HDFS /data/iot/bronze  (evento original)
      ├── HDFS /data/iot/silver/runtime-v2  (evento validado y deduplicado)
      ├── HDFS /data/iot/gold    (métricas por ventana)
      ├── Kafka iot-sensors-invalid
      ├── Kafka iot-sensors-alerts
      └── Kafka iot-sensors-metrics ──► Streamlit
```

La configuración incluida es de desarrollo: un broker, un NameNode, un DataNode, un master y un worker de Spark. Los datos se conservan en volúmenes Docker.

## Requisitos

- Docker Desktop con Docker Compose v2.
- Al menos 8 GB de memoria disponible para Docker.
- Puertos libres: `8080`, `8081`, `8501`, `9092`, `9000`, `9864` y `9870`.

No es necesario instalar Kafka, Spark, Hadoop ni Python en el equipo anfitrión.

## Inicio rápido

Desde PowerShell:

```powershell
Copy-Item .env.example .env
docker compose up --build -d
docker compose ps
```

También se puede ejecutar:

```powershell
.\scripts\start.ps1
```

La primera ejecución tarda más porque descarga las imágenes y el conector Spark-Kafka. Después abre:

- Dashboard IoT: http://localhost:8501
- Interfaz de Spark: http://localhost:8080
- Interfaz del worker: http://localhost:8081
- Explorador HDFS: http://localhost:9870

Spark utiliza un watermark de dos minutos. Las primeras métricas cerradas pueden tardar unos minutos en aparecer; los valores se pueden cambiar en `.env`.

## Verificación

Revisar los procesos y registros:

```powershell
docker compose ps
docker compose logs -f producer spark-streaming dashboard
```

Listar tópicos:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list
```

Consumir algunos eventos originales:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic iot-sensors-raw --max-messages 5
```

Comprobar las capas de HDFS:

```powershell
docker compose exec namenode hdfs dfs -ls -R /data/iot
docker compose exec namenode hdfs dfs -du -h /data/iot
```

## Configuración de la simulación

Edita `.env` antes de iniciar:

| Variable | Valor inicial | Función |
|---|---:|---|
| `SENSOR_COUNT` | 20 | Número de sensores virtuales |
| `EVENTS_PER_SECOND` | 5 | Tasa total aproximada |
| `LATE_EVENT_RATE` | 0.02 | Probabilidad de evento atrasado |
| `DUPLICATE_EVENT_RATE` | 0.01 | Probabilidad de duplicado |
| `INVALID_EVENT_RATE` | 0.01 | Probabilidad de omitir temperatura |
| `STREAM_TRIGGER` | 10 seconds | Intervalo de micro-lotes Spark |
| `WATERMARK_DELAY` | 2 minutes | Tolerancia para eventos tardíos |
| `CHECKPOINT_ROOT` | `/checkpoints/iot/runtime-v2` | Espacio de recuperación de las consultas Spark |
| `SILVER_PATH` | `/data/iot/silver/runtime-v2` | Salida versionada de datos limpios y deduplicados |

## Pruebas locales

Las pruebas del contrato de eventos solo necesitan Python 3.11 o compatible:

```powershell
python -m unittest discover -s tests -v
```

## Detener la plataforma

```powershell
.\scripts\stop.ps1
```

Esto conserva los volúmenes. Para borrar deliberadamente todos los datos y checkpoints de la demostración:

```powershell
docker compose down -v
```

## Decisiones de diseño

- `sensor_id` es la clave Kafka para conservar el orden por sensor.
- Cada consulta Spark tiene un checkpoint independiente en HDFS.
- Bronze conserva la carga original; Silver contiene datos válidos; Gold contiene agregados.
- Silver se particiona por fecha y hora del evento, evitando una partición por sensor.
- El dashboard consume Kafka en lugar de consultar HDFS repetidamente.
- Los duplicados se eliminan por `event_id` dentro del límite del watermark.

