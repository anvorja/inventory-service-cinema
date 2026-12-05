"""Cada topic que consume el servicio tiene su schema, y el evento se valida antes de procesarlo."""
import json

import pytest

from app.kafka import consumer
from app.kafka.contracts import InvalidEvent, _SCHEMAS, checked, known_topics

TOPICS = sorted(consumer.TOPICS)


def _ejemplo(nodo: dict):
    """Un valor mínimo que cumple el schema: solo los campos obligatorios."""
    if "enum" in nodo:
        return nodo["enum"][0]
    tipo = nodo.get("type", "object")
    tipo = next(t for t in tipo if t != "null") if isinstance(tipo, list) else tipo
    if tipo == "object":
        props = nodo.get("properties", {})
        return {campo: _ejemplo(props.get(campo, {})) for campo in nodo.get("required", [])}
    if tipo == "array":
        return [_ejemplo(nodo["items"])] if "items" in nodo else []
    if tipo == "string":
        return {"email": "secreto@cinemaplus.co", "date-time": "2026-12-05T10:00:00+00:00",
                "date": "2026-12-05"}.get(nodo.get("format"), "secreto")
    return {"integer": 7, "number": 7.5, "boolean": True}[tipo]


def _schema(topic):
    return json.loads((_SCHEMAS / f"{topic}-value.json").read_text())


def test_cada_topic_que_consume_tiene_su_schema():
    assert set(TOPICS) <= known_topics()


@pytest.mark.parametrize("topic", TOPICS)
def test_evento_valido_pasa_y_un_campo_desconocido_se_ignora(topic):
    evento = {**_ejemplo(_schema(topic)), "campo_que_aun_no_conoce": 1}
    assert checked(topic, json.dumps(evento).encode()) == evento


@pytest.mark.parametrize("topic", TOPICS)
def test_falta_un_campo_obligatorio_y_se_rechaza_sin_mostrar_valores(topic):
    for campo in _schema(topic)["required"]:
        evento = _ejemplo(_schema(topic))
        del evento[campo]
        with pytest.raises(InvalidEvent, match=campo) as error:
            checked(topic, json.dumps(evento).encode())
        assert "secreto" not in str(error.value)


@pytest.mark.parametrize("topic", TOPICS)
def test_tipo_equivocado_se_rechaza_sin_mostrar_el_valor(topic):
    campo = _schema(topic)["required"][0]
    evento = {**_ejemplo(_schema(topic)), campo: ["secreto"]}
    with pytest.raises(InvalidEvent) as error:
        checked(topic, json.dumps(evento).encode())
    assert "secreto" not in str(error.value)


@pytest.mark.parametrize("crudo", [b"no es json", b"", None, b"[1, 2]"])
def test_mensaje_que_no_es_un_evento_se_rechaza(crudo):
    with pytest.raises(InvalidEvent):
        checked(TOPICS[0], crudo)
