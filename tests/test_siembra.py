"""El cupo inicial viene de catalog-service: al arrancar o cuando llega una orden de una película nueva."""
import asyncio

from app import main
from tests.conftest import con_inventario, cupo, procesar, sembrar

ORDEN = {"order_id": 7, "movie_id": 1, "quantity": 3, "user_id": 2, "user_email": "ana@cinemaplus.co"}


def test_sembrar_no_pisa_un_cupo_que_ya_existe():
    sembrar(1, 10)
    sembrar(1, 50)
    assert cupo() == 10


def test_al_arrancar_siembra_todas_las_peliculas(catalog):
    catalog.cupos = {1: 100, 2: 40}
    con_inventario(main._seed_from_catalog)
    assert (cupo(1), cupo(2)) == (100, 40)


def test_pelicula_nueva_se_siembra_al_llegar_su_orden(catalog, publicados):
    catalog.cupos = {1: 20}
    procesar("order.created", **ORDEN)
    assert cupo() == 17 and publicados[0][0] == "inventory.reserved"


def test_pelicula_que_no_existe_se_rechaza(catalog, publicados):
    procesar("order.created", **ORDEN)
    assert [t for t, _ in publicados] == ["inventory.insufficient"]


def test_catalog_caido_se_reintenta_antes_de_rechazar(catalog, publicados, monkeypatch):
    from app.kafka import consumer
    catalog.caido = True
    from app.core import http
    monkeypatch.setattr(consumer, "_SEED_ATTEMPTS", 3)
    procesar("order.created", **ORDEN)
    # Cada intento largo hace sus reintentos rápidos (app/core/http.py).
    assert len(catalog.peticiones) == 3 * http.ATTEMPTS
    assert [t for t, _ in publicados] == ["inventory.insufficient"]


def test_catalog_que_vuelve_a_mitad_de_los_reintentos(catalog, publicados, monkeypatch):
    from app.kafka import consumer
    catalog.cupos = {1: 20}
    catalog.caido = True
    dormir = asyncio.sleep

    async def vuelve(_):
        catalog.caido = False
        await dormir(0)
    monkeypatch.setattr(consumer.asyncio, "sleep", vuelve)
    procesar("order.created", **ORDEN)
    assert cupo() == 17
