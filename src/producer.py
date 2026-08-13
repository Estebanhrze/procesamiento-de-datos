"""Simulador de sensores que publica eventos en Kafka."""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import time

from kafka import KafkaProducer

from src.events import create_sensors


logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("iot-producer")
RUNNING = True


def env_float(name: str, default: float) -> float:
    value = float(os.getenv(name, str(default)))
    if value < 0:
        raise ValueError(f"{name} no puede ser negativo")
    return value


def stop_handler(_signum: int, _frame: object) -> None:
    global RUNNING
    RUNNING = False


def main() -> None:
    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)
    sensor_count = int(os.getenv("SENSOR_COUNT", "20"))
    rate = env_float("EVENTS_PER_SECOND", 5)
    if rate == 0:
        raise ValueError("EVENTS_PER_SECOND debe ser mayor que cero")
    late_rate = env_float("LATE_EVENT_RATE", 0.02)
    duplicate_rate = env_float("DUPLICATE_EVENT_RATE", 0.01)
    invalid_rate = env_float("INVALID_EVENT_RATE", 0.01)
    sensors = create_sensors(sensor_count)
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        acks="all",
        retries=10,
        linger_ms=20,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )
    LOGGER.info("Iniciando %s sensores a %.2f eventos/s", sensor_count, rate)
    last_event: dict | None = None
    sent = 0
    try:
        while RUNNING:
            sensor = random.choice(sensors)
            event = sensor.next_event(late=random.random() < late_rate)
            if last_event and random.random() < duplicate_rate:
                event = last_event.copy()
            if random.random() < invalid_rate:
                event.pop("temperature", None)
            producer.send("iot-sensors-raw", key=event.get("sensor_id", sensor.sensor_id), value=event)
            last_event = event
            sent += 1
            if sent % max(1, int(rate * 10)) == 0:
                LOGGER.info("Eventos enviados: %s", sent)
            time.sleep(1 / rate)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        LOGGER.info("Productor detenido; total enviado=%s", sent)


if __name__ == "__main__":
    main()
