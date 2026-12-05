"""
Las pruebas usan un Redis desechable, que se vacía en cada prueba. Se fija aquí, encima de cualquier variable o .env,
para no tocar nunca el de desarrollo. Kafka y catalog-service se simulan.
"""
import asyncio
import json
import os

os.environ["REDIS_URL"] = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")
os.environ["KAFKA_BOOTSTRAP_SERVERS"] = ""
os.environ["CATALOG_SERVICE_URL"] = "http://catalog.pruebas"
os.environ["INTERNAL_SERVICE_TOKEN"] = "interno-de-pruebas"

import httpx  # noqa: E402
import pytest  # noqa: E402
import redis  # noqa: E402
from redis.asyncio import Redis  # noqa: E402

from app.kafka import consumer  # noqa: E402
from app.services.inventory import InventoryService  # noqa: E402

REDIS_URL = os.environ["REDIS_URL"]


@pytest.fixture(autouse=True)
def _limpio():
    redis.from_url(REDIS_URL).flushdb()


@pytest.fixture
def publicados(monkeypatch):
    """Lo que el servicio publica en Kafka."""
    eventos: list[tuple[str, dict]] = []

    async def publish(topic, payload):
        eventos.append((topic, payload))

    monkeypatch.setattr(consumer, "publish_event", publish)
    return eventos


@pytest.fixture
def catalog(monkeypatch):
    """catalog-service simulado: cupo por película; una película que falta da 404."""
    class Catalog:
        cupos: dict[int, int] = {}
        caido = False
        peticiones: list[httpx.Request] = []

    def transporte(req):
        Catalog.peticiones.append(req)
        if Catalog.caido:
            raise httpx.ConnectError("sin red", request=req)
        if req.url.path == "/api/v1/movies":
            return httpx.Response(200, json=[{"id": m, "available_tickets": c} for m, c in Catalog.cupos.items()])
        movie_id = int(req.url.path.rsplit("/", 1)[1])
        if movie_id not in Catalog.cupos:
            return httpx.Response(404)
        return httpx.Response(200, json={"id": movie_id, "available_tickets": Catalog.cupos[movie_id]})

    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(transporte), **kw))
    monkeypatch.setattr(consumer, "_RETRY_DELAY_SECONDS", 0)
    return Catalog


def con_inventario(funcion):
    """Corre funcion(inventario) con un cliente de Redis propio de ese bucle de eventos."""
    async def correr():
        r = Redis.from_url(REDIS_URL, decode_responses=True)
        try:
            return await funcion(InventoryService(r))
        finally:
            await r.aclose()
    return asyncio.run(correr())


class Mensaje:
    """Como un ConsumerRecord de aiokafka: headers es una tupla de (nombre, bytes)."""
    def __init__(self, topic, payload, headers=()):
        self.topic = topic
        self.headers = headers
        self.value = payload if isinstance(payload, bytes) else json.dumps(payload).encode()


def procesar(topic, **payload):
    return con_inventario(lambda inv: consumer._process(Mensaje(topic, payload), inv))


def cupo(movie_id=1):
    return con_inventario(lambda inv: inv.get(movie_id))


def sembrar(movie_id=1, disponibles=10):
    return con_inventario(lambda inv: inv.seed(movie_id, disponibles))
