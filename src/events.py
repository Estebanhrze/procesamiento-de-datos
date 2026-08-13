"""Contrato y generación realista de eventos IoT."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import random
import uuid


LOCATIONS = ("bogota-norte", "bogota-centro", "bogota-sur")


@dataclass
class SensorState:
    sensor_id: str
    location: str
    temperature: float
    humidity: float

    def next_event(self, *, late: bool = False) -> dict:
        self.temperature = min(45.0, max(5.0, self.temperature + random.gauss(0, 0.35)))
        self.humidity = min(100.0, max(10.0, self.humidity + random.gauss(0, 0.8)))
        event_time = datetime.now(timezone.utc)
        if late:
            event_time -= timedelta(seconds=random.randint(30, 240))
        return {
            "event_id": str(uuid.uuid4()),
            "sensor_id": self.sensor_id,
            "sensor_type": "ambiental",
            "timestamp": event_time.isoformat(),
            "temperature": round(self.temperature, 2),
            "humidity": round(self.humidity, 2),
            "location": self.location,
        }


def create_sensors(count: int) -> list[SensorState]:
    if count < 1:
        raise ValueError("count debe ser mayor que cero")
    return [
        SensorState(
            sensor_id=f"sensor-{index:04d}",
            location=LOCATIONS[index % len(LOCATIONS)],
            temperature=random.uniform(18, 30),
            humidity=random.uniform(40, 75),
        )
        for index in range(1, count + 1)
    ]


def validate_event(event: dict) -> list[str]:
    errors: list[str] = []
    required = {"event_id", "sensor_id", "sensor_type", "timestamp", "temperature", "humidity", "location"}
    missing = required.difference(event)
    if missing:
        errors.append(f"campos faltantes: {', '.join(sorted(missing))}")
        return errors
    try:
        datetime.fromisoformat(str(event["timestamp"]).replace("Z", "+00:00"))
    except ValueError:
        errors.append("timestamp invalido")
    if not -50 <= float(event["temperature"]) <= 100:
        errors.append("temperatura fuera de rango")
    if not 0 <= float(event["humidity"]) <= 100:
        errors.append("humedad fuera de rango")
    return errors

