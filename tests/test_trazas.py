"""La reserva sale a Kafka dentro de la traza de la orden: booking la ve como parte de la misma compra."""
import asyncio

import pytest
from fastapi.testclient import TestClient

from app.core import telemetry
from app.kafka import producer
from tests.conftest import Mensaje, con_inventario, sembrar

TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
HEADERS = (("traceparent", f"00-{TRACE_ID}-00f067aa0ba902b7-01".encode()),)
ORDEN = {"order_id": 7, "movie_id": 1, "quantity": 3, "user_id": 2, "user_email": "ana@cinemaplus.co", "showtime_id": 5}


class _Producer:
    def __init__(self):
        self.sent = []

    async def send_and_wait(self, topic, value=None, key=None, headers=None):
        self.sent.append((topic, dict(headers or [])))


def test_la_reserva_sale_con_la_traza_de_la_orden(monkeypatch):
    from app.kafka import consumer
    fake = _Producer()
    monkeypatch.setattr(producer, "_producer", fake)
    sembrar(1, 10)

    con_inventario(lambda inv: consumer._process(Mensaje("order.created", ORDEN, HEADERS), inv))

    [(topic, headers)] = fake.sent
    assert topic == "inventory.reserved" and TRACE_ID in headers["traceparent"].decode()


def test_un_mensaje_sin_traza_empieza_una_nueva():
    async def dentro():
        with telemetry.consuming("order.created", ()):
            return telemetry.current_trace_id()
    assert asyncio.run(dentro()) not in (None, TRACE_ID)


@pytest.fixture
def client(catalog):
    from app.main import app
    with TestClient(app) as c:
        yield c


def test_la_respuesta_trae_el_id_de_la_peticion(client):
    sembrar(1, 10)
    request_id = client.get("/inventory/1").headers[telemetry.REQUEST_ID_HEADER]
    assert len(request_id) == 32 and int(request_id, 16)
