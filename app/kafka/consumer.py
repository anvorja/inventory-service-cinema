# app/kafka/consumer.py
import asyncio
import logging
import random
import ssl
from datetime import datetime, timezone

import httpx
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.errors import CommitFailedError, KafkaConnectionError

from app.core import http
from app.core.config import settings
from app.core.telemetry import consuming
from app.kafka.contracts import checked
from app.kafka.producer import publish_event
from app.services.inventory import InventoryService

logger = logging.getLogger(__name__)

# order.refunded: la boleta reembolsada vuelve a estar a la venta.
TOPICS = ["order.created", "inventory.release", "order.refunded"]
_RETRY_DELAY_SECONDS = 5
_SEED_ATTEMPTS = 10
_RESTART_DELAY_SECONDS = 10


async def _seed_movie_on_demand(inventory: InventoryService, movie_id: int) -> bool:
    """
    Siembra el cupo de una película consultando catalog-service. False si la
    película no existe. Si catalog no responde se le espera un poco: no es lo
    mismo que estar agotada.
    """
    url = f"{settings.CATALOG_SERVICE_URL}/api/v1/movies/{movie_id}"
    for attempt in range(1, _SEED_ATTEMPTS + 1):
        try:
            resp = await http.arequest("GET", url, timeout=5.0)
            if resp.status_code == 404:
                logger.warning("Movie %s not found in catalog — cannot seed inventory", movie_id)
                return False
            resp.raise_for_status()
            await inventory.seed(movie_id, int(resp.json()["available_tickets"]))
            return True
        except httpx.HTTPError as exc:
            logger.warning("catalog no responde (%d/%d) | movie_id=%s | %r", attempt, _SEED_ATTEMPTS, movie_id, exc)
            # Al azar alrededor de la pausa: las copias de inventory no vuelven a catalog todas a la vez.
            await asyncio.sleep(_RETRY_DELAY_SECONDS * random.uniform(0.5, 1.5))
    return False


async def _handle_order_created(payload: dict, inventory: InventoryService) -> None:
    order_id = payload.get("order_id")
    movie_id = payload.get("movie_id")
    quantity = payload.get("quantity", 0)
    user_id = payload.get("user_id")
    user_email = payload.get("user_email", "?")
    showtime_id = payload.get("showtime_id")

    logger.info(
        "order.created received | movie_id=%s | qty=%s | user=%s",
        movie_id, quantity, user_email,
    )

    result = await inventory.reserve(movie_id, quantity, order_id=order_id)

    if result == -2:
        # Inventario no sembrado — intentar siembra on-demand desde catalog-service
        logger.warning(
            "Inventory not seeded for movie_id=%s — attempting on-demand seed", movie_id
        )
        seeded = await _seed_movie_on_demand(inventory, movie_id)
        if seeded:
            result = await inventory.reserve(movie_id, quantity, order_id=order_id)
        else:
            result = -1  # Tratar como insuficiente si no se pudo sembrar

    if result == -1:
        logger.warning(
            "Inventory insufficient | movie_id=%s | qty_requested=%s | user=%s",
            movie_id, quantity, user_email,
        )
        evt: dict = {
            "order_id": order_id,
            "movie_id": movie_id,
            "quantity_requested": quantity,
            "user_id": user_id,
            "user_email": user_email,
        }
        if showtime_id is not None:
            evt["showtime_id"] = showtime_id
        await publish_event("inventory.insufficient", evt)
        return

    if result == -3:
        # Reservation already exists — booking may have missed the original inventory.reserved
        # event (e.g. consumer restart with auto_offset_reset=latest). Re-publish so booking
        # can proceed; the handler is idempotent on the booking side.
        logger.info(
            "Duplicate reservation — re-publishing inventory.reserved | order_id=%s | movie_id=%s",
            order_id, movie_id,
        )
        dup_evt: dict = {
            "order_id": order_id,
            "movie_id": movie_id,
            "quantity": quantity,
            # El cupo de ahora: el schema no admite negativos y booking apartaría el aviso en la cola de errores.
            "remaining": max(await inventory.get(movie_id) or 0, 0),
            "user_id": user_id,
            "user_email": user_email,
        }
        if showtime_id is not None:
            dup_evt["showtime_id"] = showtime_id
        await publish_event("inventory.reserved", dup_evt)
        return

    logger.info(
        "Inventory reserved | movie_id=%s | qty=%s | remaining=%s",
        movie_id, quantity, result,
    )
    reserved_evt: dict = {
        "order_id": order_id,
        "movie_id": movie_id,
        "quantity": quantity,
        "remaining": result,
        "user_id": user_id,
        "user_email": user_email,
    }
    if showtime_id is not None:
        reserved_evt["showtime_id"] = showtime_id
    await publish_event("inventory.reserved", reserved_evt)


async def _handle_inventory_release(payload: dict, inventory: InventoryService) -> None:
    order_id = payload.get("order_id")
    movie_id = payload.get("movie_id")
    quantity = payload.get("quantity", 0)

    if not movie_id or quantity <= 0:
        logger.warning("inventory.release payload inválido: %s", payload)
        return

    await inventory.release(movie_id, quantity, order_id=order_id)


def _read(topic: str, raw: bytes) -> dict:
    """Lanza si el mensaje no es válido."""
    payload = checked(topic, raw)
    payload = {**payload, **{field: int(payload[field]) for field in ("order_id", "movie_id", "quantity")}}
    # Una cantidad negativa pasaría la comprobación de cupo y lo aumentaría.
    if payload["quantity"] <= 0:
        raise ValueError(f"cantidad inválida: {payload['quantity']}")
    return payload


async def _process(msg, inventory: InventoryService) -> None:
    """Dentro de la traza de quien publicó el mensaje: lo que se publique ahora la continúa."""
    with consuming(msg.topic, msg.headers):
        await _process_traced(msg, inventory)


async def _process_traced(msg, inventory: InventoryService) -> None:
    try:
        payload = _read(msg.topic, msg.value)
    except (ValueError, TypeError, KeyError) as exc:
        logger.error("Mensaje apartado en la cola de errores | topic=%s | %r", msg.topic, exc)
        await publish_event(f"{msg.topic}.dlq", {
            "original_topic": msg.topic,
            "original_payload": (msg.value or b"").decode("utf-8", errors="replace"),
            "error": repr(exc),
            "failed_at": datetime.now(timezone.utc).isoformat(),
        })
        return
    if msg.topic == "order.created":
        await _handle_order_created(payload, inventory)
    else:
        await _handle_inventory_release(payload, inventory)


async def _commit(consumer: AIOKafkaConsumer) -> None:
    """Si el grupo se reorganizó mientras tanto, otra copia vuelve a leer el mensaje: no hay que reiniciar nada."""
    try:
        await consumer.commit()
    except CommitFailedError:
        logger.warning("El mensaje lo volverá a leer otra copia del servicio")


async def _run_consumer(inventory: InventoryService) -> None:
    ssl_context = ssl.create_default_context()
    consumer = AIOKafkaConsumer(
        *TOPICS,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        security_protocol=settings.KAFKA_SECURITY_PROTOCOL,
        sasl_mechanism="PLAIN",
        sasl_plain_username=settings.KAFKA_API_KEY,
        sasl_plain_password=settings.KAFKA_API_SECRET,
        ssl_context=ssl_context,
        group_id=settings.KAFKA_GROUP_ID,
        retry_backoff_ms=1000,  # con Kafka caído, un intento por segundo y no cientos
        request_timeout_ms=15_000,  # un nodo que muere sin avisar no contesta nunca: no esperarlo 40 s
        metadata_max_age_ms=30_000,  # cada cuánto busca temas nuevos: con el valor de fábrica tardaba 5 minutos
        # Solo debe reaccionar a órdenes nuevas; el backlog histórico puede compensar dos veces.
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )

    await consumer.start()
    # Fija el punto de partida: sin él, un reinicio antes del primer mensaje se saltaría lo que llegó entretanto.
    for partition in consumer.assignment():
        await consumer.position(partition)
    await _commit(consumer)
    logger.info(
        "Inventory consumer started | topics=%s | group=%s",
        TOPICS, settings.KAFKA_GROUP_ID,
    )

    try:
        async for msg in consumer:
            try:
                await _process(msg, inventory)
            except Exception as exc:
                # Redis o Kafka no responden. Reservar y liberar son idempotentes por orden: se reintenta.
                logger.error("Se reintenta %s en %ds: %s", msg.topic, _RETRY_DELAY_SECONDS, exc)
                await asyncio.sleep(_RETRY_DELAY_SECONDS)
                consumer.seek(TopicPartition(msg.topic, msg.partition), msg.offset)
                continue
            await _commit(consumer)
    finally:
        await consumer.stop()
        logger.info("Inventory consumer stopped")


async def start_consumer(inventory: InventoryService) -> None:
    """
    Supervisor loop: reinicia el consumer si falla.
    Solo termina cuando la tarea es cancelada (shutdown limpio).
    """
    if not settings.KAFKA_BOOTSTRAP_SERVERS:
        logger.warning("KAFKA_BOOTSTRAP_SERVERS not set — consumer disabled")
        return

    while True:
        try:
            await _run_consumer(inventory)
            break  # salida limpia (solo ocurre si CancelledError se propaga)
        except asyncio.CancelledError:
            logger.info("Inventory consumer task cancelled — shutting down")
            raise
        except KafkaConnectionError as e:
            logger.error("Kafka connection lost: %s — restarting in %ds", e, _RESTART_DELAY_SECONDS)
        except Exception as e:
            logger.error("Consumer crashed: %s — restarting in %ds", e, _RESTART_DELAY_SECONDS)

        await asyncio.sleep(_RESTART_DELAY_SECONDS)
