"""Consulta y ajuste manual del cupo."""
import pytest
from fastapi.testclient import TestClient

from app.main import app
from tests.conftest import cupo, sembrar

INTERNO = {"X-Internal-Token": "interno-de-pruebas"}


@pytest.fixture
def client(catalog):
    # Con «with» arranca el lifespan: abre Redis en el bucle de la app. Sin Kafka configurado no lo usa.
    with TestClient(app) as c:
        yield c


def test_consultar_cupo(client):
    sembrar(1, 10)
    assert client.get("/inventory/1").json() == {"movie_id": 1, "available_tickets": 10}
    assert client.get("/inventory/99").status_code == 404


def test_ajuste_manual_solo_con_token_interno(client):
    assert client.post("/inventory/1/sync?available=30").status_code == 401
    assert client.post("/inventory/1/sync?available=30", headers={"X-Internal-Token": "otro"}).status_code == 401
    assert client.post("/inventory/1/sync?available=30", headers=INTERNO).status_code == 200
    assert cupo() == 30
    assert client.post("/inventory/1/sync?available=-1", headers=INTERNO).status_code == 422


def test_health_sin_kafka_dice_degradado(client):
    assert client.get("/health").json() == {"status": "degraded", "consumer": "stopped", "redis": "connected"}
