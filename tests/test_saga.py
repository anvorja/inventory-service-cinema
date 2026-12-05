"""El papel de inventory en la saga de compra: reservar, rechazar y devolver cupo."""
from tests.conftest import Mensaje, con_inventario, cupo, procesar, sembrar
from app.kafka import consumer, producer

ORDEN = {"order_id": 7, "movie_id": 1, "quantity": 3, "user_id": 2, "user_email": "ana@cinemaplus.co", "showtime_id": 5}


def test_reserva_descuenta_y_avisa(publicados):
    sembrar(1, 10)
    procesar("order.created", **ORDEN)
    assert cupo() == 7
    [(topic, evento)] = publicados
    assert topic == "inventory.reserved"
    assert (evento["order_id"], evento["remaining"], evento["showtime_id"]) == (7, 7, 5)


def test_la_misma_orden_no_reserva_dos_veces_pero_vuelve_a_avisar(publicados):
    # Kafka entrega al menos una vez, y booking pudo perder el primer aviso.
    sembrar(1, 10)
    procesar("order.created", **ORDEN)
    procesar("order.created", **ORDEN)
    assert cupo() == 7
    assert [t for t, _ in publicados] == ["inventory.reserved", "inventory.reserved"]
    assert [e["remaining"] for _, e in publicados] == [7, 7]  # el repetido avisa el cupo real, nunca un negativo


def test_sin_cupo_suficiente_rechaza(publicados):
    sembrar(1, 2)
    procesar("order.created", **ORDEN)
    assert cupo() == 2
    [(topic, evento)] = publicados
    assert topic == "inventory.insufficient" and evento["quantity_requested"] == 3


def test_el_ultimo_cupo_se_lo_lleva_uno_solo(publicados):
    import asyncio

    sembrar(1, 3)

    async def a_la_vez(inv):
        await asyncio.gather(*(consumer._handle_order_created(ORDEN | {"order_id": i}, inv) for i in range(10)))
    con_inventario(a_la_vez)
    assert cupo() == 0
    assert [t for t, _ in publicados].count("inventory.reserved") == 1


def test_liberar_devuelve_lo_de_esa_orden_una_sola_vez(publicados):
    sembrar(1, 10)
    procesar("order.created", **ORDEN)
    for _ in range(2):
        procesar("inventory.release", order_id=7, movie_id=1, quantity=3)
    assert cupo() == 10


def test_liberar_una_orden_que_no_reservo_no_suma(publicados):
    # Una orden rechazada por cupo también se compensa: no debe crear boletas de la nada.
    sembrar(1, 2)
    procesar("order.created", **ORDEN)
    procesar("inventory.release", order_id=7, movie_id=1, quantity=3)
    assert cupo() == 2


def test_reembolso_devuelve_las_boletas(publicados):
    sembrar(1, 10)
    procesar("order.created", **ORDEN)
    procesar("order.refunded", order_id=7, user_id=2, user_email="ana@cinemaplus.co", movie_id=1, quantity=3,
             total_amount=36000)
    assert cupo() == 10


def test_mensaje_roto_o_cantidad_invalida_va_a_la_cola_de_errores(publicados):
    sembrar(1, 10)
    con_inventario(lambda inv: consumer._process(Mensaje("order.created", b"no es json"), inv))
    procesar("order.created", **(ORDEN | {"quantity": -5}))
    procesar("order.created", **(ORDEN | {"movie_id": None}))
    assert [t for t, _ in publicados] == ["order.created.dlq"] * 3
    assert cupo() == 10  # -5 no puede aumentar el cupo


def test_los_eventos_de_una_compra_van_con_su_order_id_como_clave():
    assert producer.key_of({"order_id": 7, "movie_id": 1}) == b"7"
    assert producer.key_of({"original_topic": "order.created", "error": "roto"}) is None  # la cola de errores no lleva
