# app/kafka/contracts.py — cada evento se valida contra el schema de su topic antes de procesarlo.
"""
Las copias de los schemas (app/kafka/schemas) vienen de kafka-schemas-cinema: se actualizan allá con copias.py, no a
mano aquí. Lector tolerante: se exigen los campos obligatorios, los tipos y los enums, pero un campo que no está en el
schema se ignora, para que un productor pueda agregar uno opcional sin romper a quien todavía no lo conoce.
"""
import json
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft7Validator
from jsonschema.exceptions import best_match

_SCHEMAS = Path(__file__).parent / "schemas"


class InvalidEvent(ValueError):
    """El evento no cumple el schema de su topic: reintentar no sirve, se aparta en la cola de errores."""


def _tolerant(node: Any) -> Any:
    if isinstance(node, dict):
        return {key: _tolerant(value) for key, value in node.items() if key != "additionalProperties"}
    if isinstance(node, list):
        return [_tolerant(value) for value in node]
    return node


@cache
def _validator(topic: str) -> Draft7Validator:
    return Draft7Validator(_tolerant(json.loads((_SCHEMAS / f"{topic}-value.json").read_text())))


def checked(topic: str, raw: bytes | None) -> dict[str, Any]:
    """El evento ya leído. Lanza InvalidEvent si no es JSON o no cumple el schema; nunca devuelve uno a medias."""
    try:
        payload = json.loads(raw or b"")
    except ValueError as exc:
        raise InvalidEvent(f"{topic}: no es JSON ({exc})") from exc
    error = best_match(_validator(topic).iter_errors(payload))
    if error is not None:
        where = "/".join(map(str, error.absolute_path)) or "raíz"
        # Sin el valor recibido: puede traer datos personales y este texto va a los logs.
        rule = error.message if error.validator == "required" else f"{error.validator} {error.validator_value!r}"
        raise InvalidEvent(f"{topic} no cumple su schema en {where}: {rule}")
    return payload


def known_topics() -> set[str]:
    return {path.name.removesuffix("-value.json") for path in _SCHEMAS.glob("*-value.json")}
