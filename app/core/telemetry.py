# app/core/telemetry.py — igual en todos los servicios en Python.
"""
Trazas con OpenTelemetry. Cada petición recibe un trace_id que sigue por HTTP y por Kafka en el encabezado W3C
`traceparent`, sale en cada línea de log y vuelve al cliente en `X-Request-Id`. Con OTEL_EXPORTER_OTLP_ENDPOINT las
trazas se envían (a Jaeger, en local); sin él, el id igual viaja y queda en los logs.
"""
import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from opentelemetry import propagate, trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind

REQUEST_ID_HEADER = "X-Request-Id"
LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - trace_id=%(trace_id)s - %(message)s"

_tracer = trace.get_tracer(__name__)


class _TraceIdFilter(logging.Filter):
    """Pone el trace_id de la petición o del evento en curso en cada línea de log ("-" si no hay)."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.trace_id = current_trace_id() or "-"
        return True


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
    for handler in logging.getLogger().handlers:
        handler.addFilter(_TraceIdFilter())


def setup(app, service: str) -> None:
    """Instrumenta la app (peticiones que llegan) y httpx (las que salen hacia otros servicios)."""
    provider = TracerProvider(resource=Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", service)}))
    if os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"):
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app, excluded_urls="health,metrics")
    HTTPXClientInstrumentor().instrument()

    @app.middleware("http")
    async def _request_id(request, call_next):
        response = await call_next(request)
        if trace_id := current_trace_id():
            response.headers[REQUEST_ID_HEADER] = trace_id
        return response


def current_trace_id() -> str | None:
    context = trace.get_current_span().get_span_context()
    return trace.format_trace_id(context.trace_id) if context.is_valid else None


def trace_context() -> dict[str, str] | None:
    """El contexto en curso, para guardarlo con un evento de la outbox: se publica después, desde otra tarea."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier or None


def kafka_headers(context: dict[str, str] | None = None) -> list[tuple[str, bytes]]:
    """Encabezados de Kafka con el contexto dado (el guardado en la outbox) o, si no se da, con el que está en curso."""
    carrier = trace_context() if context is None else context
    return [(key, value.encode()) for key, value in (carrier or {}).items()]


@contextmanager
def consuming(topic: str, headers: Any) -> Iterator[None]:
    """Procesa un mensaje dentro de la traza de quien lo publicó."""
    carrier = {key: value.decode("utf-8", errors="replace") for key, value in headers or () if value is not None}
    with _tracer.start_as_current_span(f"{topic} process", context=propagate.extract(carrier), kind=SpanKind.CONSUMER,
                                       attributes={"messaging.system": "kafka", "messaging.destination.name": topic}):
        yield
