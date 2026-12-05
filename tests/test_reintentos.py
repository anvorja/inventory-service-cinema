"""Reintentos de las llamadas a otros servicios: qué se repite, cuánto se espera y cuándo se deja de insistir."""
import asyncio

import httpx
import pytest

from app.core import http


@pytest.fixture
def servidor(monkeypatch):
    """Responde con la lista `respuestas` en orden (un número es un código; una excepción se lanza) y anota las
    esperas en vez de hacerlas."""
    class Servidor:
        respuestas: list = []
        peticiones: list[httpx.Request] = []
        esperas: list[float] = []  # la misma lista durante toda la prueba: sleep la llena

    def transporte(request):
        Servidor.peticiones.append(request)
        siguiente = Servidor.respuestas.pop(0)
        if isinstance(siguiente, Exception):
            raise siguiente
        return httpx.Response(siguiente, json={})

    real, real_async = httpx.Client, httpx.AsyncClient
    monkeypatch.setattr(httpx, "Client", lambda **kw: real(transport=httpx.MockTransport(transporte), **kw))
    monkeypatch.setattr(httpx, "AsyncClient",
                        lambda **kw: real_async(transport=httpx.MockTransport(transporte), **kw))
    monkeypatch.setattr(http.time, "sleep", Servidor.esperas.append)

    async def esperar(segundos):
        Servidor.esperas.append(segundos)
    monkeypatch.setattr(http.asyncio, "sleep", esperar)
    return Servidor


def _caida(request=None):
    return httpx.ConnectError("conexión rechazada")


def test_una_consulta_se_repite_ante_un_503_y_sale_bien(servidor):
    servidor.respuestas = [503, 502, 200]
    assert http.request("GET", "http://otro/api").status_code == 200
    assert len(servidor.peticiones) == 3 and len(servidor.esperas) == 2


def test_una_consulta_que_no_contesta_a_tiempo_se_repite(servidor):
    servidor.respuestas = [httpx.ReadTimeout("lento"), 200]
    assert http.request("GET", "http://otro/api").status_code == 200


def test_tras_tres_intentos_devuelve_la_ultima_respuesta(servidor):
    servidor.respuestas = [503, 503, 503]
    assert http.request("GET", "http://otro/api").status_code == 503
    assert len(servidor.peticiones) == http.ATTEMPTS


def test_tras_tres_caidas_lanza_el_error_de_red(servidor):
    servidor.respuestas = [_caida(), _caida(), _caida()]
    with pytest.raises(httpx.ConnectError):
        http.request("GET", "http://otro/api")


def test_un_4xx_no_se_repite(servidor):
    servidor.respuestas = [404]
    assert http.request("GET", "http://otro/api").status_code == 404
    assert len(servidor.peticiones) == 1


@pytest.mark.parametrize("metodo", ["POST", "PUT", "PATCH", "DELETE"])
def test_un_cambio_que_llego_no_se_repite(servidor, metodo):
    """Pudo hacerse aunque no contestara bien: repetirlo lo haría dos veces."""
    servidor.respuestas = [503]
    assert http.request(metodo, "http://otro/api").status_code == 503
    servidor.respuestas = [httpx.ReadTimeout("lento")]
    with pytest.raises(httpx.ReadTimeout):
        http.request(metodo, "http://otro/api")
    assert len(servidor.peticiones) == 2


def test_un_cambio_que_no_llego_a_salir_se_repite(servidor):
    servidor.respuestas = [_caida(), httpx.ConnectTimeout("sin conexión"), 200]
    assert http.request("PATCH", "http://otro/api").status_code == 200


def test_la_espera_es_al_azar_y_crece_hasta_un_tope():
    for intento in range(1, 8):
        cota = min(http.MAX_WAIT_SECONDS, http.FIRST_WAIT_SECONDS * 2 ** (intento - 1))
        esperas = [http.wait_before(intento) for _ in range(200)]
        assert all(0 <= e <= cota for e in esperas)
        assert len(set(esperas)) > 1  # no todos los clientes esperan lo mismo


def test_no_empieza_otro_intento_si_se_acabo_el_tiempo(servidor, monkeypatch):
    reloj = iter([0.0, http.BUDGET_SECONDS + 1])
    monkeypatch.setattr(http.time, "monotonic", lambda: next(reloj))
    servidor.respuestas = [503, 200]
    assert http.request("GET", "http://otro/api").status_code == 503
    assert len(servidor.peticiones) == 1


def test_la_version_asincrona_reintenta_igual(servidor):
    servidor.respuestas = [_caida(), 503, 200]
    assert asyncio.run(http.arequest("GET", "http://otro/api")).status_code == 200
    assert len(servidor.esperas) == 2
