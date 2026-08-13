"""Dashboard en tiempo real alimentado desde el tópico de métricas."""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import json
import logging
import os
import threading
import time
from zoneinfo import ZoneInfo

from kafka import KafkaConsumer
import pandas as pd
import plotly.express as px
import streamlit as st


st.set_page_config(page_title="Sensores IoT", page_icon="📡", layout="wide")
st.title("Monitoreo de sensores IoT")
st.caption("Kafka → Spark Structured Streaming → HDFS")


LOGGER = logging.getLogger("iot-dashboard")
BOGOTA_TIMEZONE = ZoneInfo("America/Bogota")


class MetricsBuffer:
    """Buffer sincronizado entre el consumidor Kafka y Streamlit."""

    def __init__(self, maxlen: int = 600) -> None:
        self._history: deque[dict] = deque(maxlen=maxlen)
        self._lock = threading.Lock()

    def append(self, record: dict) -> None:
        with self._lock:
            self._history.append(record)

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(self._history)


def consume_metrics(buffer: MetricsBuffer) -> None:
    """Mantiene Kafka confinado a un solo hilo y se reconecta ante fallos."""
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                "iot-sensors-metrics",
                bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                group_id="iot-streamlit-dashboard",
                auto_offset_reset="latest",
                enable_auto_commit=True,
                value_deserializer=lambda value: json.loads(value.decode("utf-8")),
            )
            while True:
                batches = consumer.poll(timeout_ms=1000, max_records=200)
                for messages in batches.values():
                    for message in messages:
                        record = dict(message.value)
                        record["received_at"] = datetime.now(timezone.utc).isoformat()
                        buffer.append(record)
        except Exception:
            LOGGER.exception("El consumidor de metricas se desconecto; reintentando")
            time.sleep(3)
        finally:
            if consumer is not None:
                consumer.close(autocommit=True)


@st.cache_resource
def metrics_resource() -> MetricsBuffer:
    buffer = MetricsBuffer()
    thread = threading.Thread(target=consume_metrics, args=(buffer,), daemon=True, name="kafka-metrics-consumer")
    thread.start()
    return buffer


metrics_buffer = metrics_resource()


@st.fragment(run_every=5)
def live_panel() -> None:
    history = metrics_buffer.snapshot()
    if not history:
        st.info("Esperando las primeras métricas procesadas por Spark…")
        return

    data = pd.DataFrame(history)
    for column in ("window_start", "window_end"):
        data[column] = pd.to_datetime(data[column], utc=True)
    data["window_end_bogota"] = data["window_end"].dt.tz_convert(BOGOTA_TIMEZONE).dt.tz_localize(None)
    latest = data.sort_values("window_end").groupby("location", as_index=False).tail(1)
    c1, c2, c3 = st.columns(3)
    c1.metric("Ubicaciones", int(data["location"].nunique()))
    c2.metric("Temperatura promedio", f"{latest['avg_temperature'].mean():.1f} °C")
    c3.metric("Humedad promedio", f"{latest['avg_humidity'].mean():.1f} %")

    temperature = px.line(
        data.sort_values("window_end"),
        x="window_end_bogota",
        y="avg_temperature",
        color="location",
        markers=True,
        labels={"window_end_bogota": "Hora local (Bogotá)", "avg_temperature": "Temperatura promedio (°C)"},
    )
    st.plotly_chart(temperature, use_container_width=True)
    st.dataframe(
        latest[["location", "avg_temperature", "min_temperature", "max_temperature", "avg_humidity", "event_count"]],
        use_container_width=True,
        hide_index=True,
    )
    local_now = datetime.now(BOGOTA_TIMEZONE)
    st.caption(f"Última actualización: {local_now:%Y-%m-%d %H:%M:%S} (Bogotá, UTC-5)")


live_panel()
