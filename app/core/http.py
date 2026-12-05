# app/core/http.py — igual en todos los servicios en Python que llaman a otros.
"""
Llamadas a otros servicios con reintentos. Entre intentos se espera un tiempo al azar entre 0 y una cota que se
duplica (jitter completo): si un servicio se cae y vuelve, sus clientes no le llegan todos en el mismo instante.

Una consulta (GET) se repite si no hubo respuesta o si fue 502, 503 o 504. Un cambio (POST, PUT, PATCH, DELETE) solo
si la conexión no llegó a abrirse: el otro servicio no recibió nada. Si la recibió y no contestó a tiempo, pudo
haberlo hecho, y repetirlo lo haría dos veces.
"""
import asyncio
import logging
import random
import time

import httpx

logger = logging.getLogger(__name__)

ATTEMPTS = 3
FIRST_WAIT_SECONDS = 0.2
MAX_WAIT_SECONDS = 2.0
# No se empieza otro intento si ya pasó este tiempo: quien llama tiene a alguien esperando.
BUDGET_SECONDS = 12.0

_SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}
_RETRY_STATUS = {502, 503, 504}
# La conexión no llegó a abrirse: el otro servicio no recibió la petición.
_NOT_SENT = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)


def wait_before(attempt: int) -> float:
    """Segundos antes del intento número `attempt` (el segundo es 1): al azar entre 0 y una cota que se duplica."""
    return random.uniform(0, min(MAX_WAIT_SECONDS, FIRST_WAIT_SECONDS * 2 ** (attempt - 1)))


def _retry(method: str, outcome: httpx.Response | Exception) -> bool:
    if isinstance(outcome, _NOT_SENT):
        return True
    if method.upper() not in _SAFE_METHODS:
        return False
    return isinstance(outcome, httpx.TransportError) or (
        isinstance(outcome, httpx.Response) and outcome.status_code in _RETRY_STATUS)


def _next(method: str, url: str, attempt: int, outcome, started: float) -> float | None:
    """Cuánto esperar antes del siguiente intento, o None si no hay que reintentar."""
    if attempt >= ATTEMPTS or not _retry(method, outcome):
        return None
    wait = wait_before(attempt)
    if time.monotonic() - started + wait > BUDGET_SECONDS:
        return None
    detail = outcome.status_code if isinstance(outcome, httpx.Response) else type(outcome).__name__
    logger.warning("Se reintenta %s %s (%d/%d) en %.2fs: %s", method, url, attempt + 1, ATTEMPTS, wait, detail)
    return wait


def request(method: str, url: str, timeout: float = 10.0, **kwargs) -> httpx.Response:
    """Como httpx.request. Lanza el último error de red si ningún intento tuvo respuesta."""
    started = time.monotonic()
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with httpx.Client(timeout=timeout) as client:
                outcome = client.request(method, url, **kwargs)
        except httpx.TransportError as exc:
            outcome = exc
        wait = _next(method, url, attempt, outcome, started)
        if wait is None:
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        time.sleep(wait)
    raise AssertionError("inalcanzable")


async def arequest(method: str, url: str, timeout: float = 10.0, **kwargs) -> httpx.Response:
    """La versión asíncrona de request."""
    started = time.monotonic()
    for attempt in range(1, ATTEMPTS + 1):
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                outcome = await client.request(method, url, **kwargs)
        except httpx.TransportError as exc:
            outcome = exc
        wait = _next(method, url, attempt, outcome, started)
        if wait is None:
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        await asyncio.sleep(wait)
    raise AssertionError("inalcanzable")
