# app/kafka/producer.py
import asyncio
import json
import logging
import ssl
from typing import Any

from aiokafka import AIOKafkaProducer

from app.core.config import settings
from app.core.telemetry import kafka_headers

logger = logging.getLogger(__name__)

_producer: AIOKafkaProducer | None = None


async def start_producer() -> None:
    global _producer

    if not settings.KAFKA_BOOTSTRAP_SERVERS:
        logger.info("Kafka not configured — producer disabled")
        return

    try:
        ssl_context = ssl.create_default_context()
        _producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            security_protocol=settings.KAFKA_SECURITY_PROTOCOL,
            sasl_mechanism="PLAIN",
            sasl_plain_username=settings.KAFKA_API_KEY,
            sasl_plain_password=settings.KAFKA_API_SECRET,
            ssl_context=ssl_context,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            acks="all",
            request_timeout_ms=5000,  # un nodo que muere sin avisar no contesta nunca: no esperarlo 40 s
            enable_idempotence=True,
        )
        await _producer.start()
        logger.info("Kafka producer started")
    except Exception as e:
        logger.error("Producer failed to start: %s — continuing without Kafka", e)
        _producer = None


async def stop_producer() -> None:
    global _producer

    if _producer is not None:
        await _producer.stop()
        _producer = None
        logger.info("Kafka producer stopped")


def key_of(payload: dict[str, Any]) -> bytes | None:
    """Los eventos de una compra van con su order_id: caen en la misma partición y llegan en orden."""
    order_id = payload.get("order_id")
    return None if order_id is None else str(order_id).encode()


async def publish_event(topic: str, payload: dict[str, Any]) -> None:
    global _producer

    # Lazy restart: if the producer failed to start initially, try again now.
    if _producer is None:
        logger.warning("Kafka producer not available — attempting restart before publishing '%s'", topic)
        await start_producer()

    if _producer is None:
        logger.error("Kafka producer unavailable — '%s' NOT published. Saga will stall.", topic)
        raise RuntimeError(f"Kafka producer not available — '{topic}' not published")

    try:
        await asyncio.wait_for(_producer.send_and_wait(topic, value=payload, key=key_of(payload),
                                                         headers=kafka_headers()), 10)
        logger.info("Event published | topic=%s | keys=%s", topic, list(payload.keys()))
    except Exception as e:
        logger.error("Error publishing '%s': %s", topic, e)
        # Se reconecta en el próximo intento: tras un corte, el productor puede quedar inservible.
        failed, _producer = _producer, None
        try:
            await asyncio.wait_for(failed.stop(), 5)
        except Exception as stop_error:
            logger.warning("El productor de Kafka no cerró bien: %r", stop_error)
        raise
