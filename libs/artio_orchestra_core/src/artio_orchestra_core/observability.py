import contextvars
import json
import logging
import secrets
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional


_TRACE_CONTEXT = contextvars.ContextVar("artio_orchestra_trace_context", default=None)


@dataclass(frozen=True)
class TraceContext:
    trace_id: str
    span_id: str
    sampled: bool = True

    @property
    def traceparent(self) -> str:
        flags = "01" if self.sampled else "00"
        return "00-{}-{}-{}".format(self.trace_id, self.span_id, flags)


def new_trace_context(traceparent: Optional[str] = None) -> TraceContext:
    parsed = parse_traceparent(traceparent)
    if parsed is not None:
        return TraceContext(parsed.trace_id, secrets.token_hex(8), parsed.sampled)
    return TraceContext(secrets.token_hex(16), secrets.token_hex(8), True)


def parse_traceparent(value: Optional[str]) -> Optional[TraceContext]:
    if not value:
        return None
    parts = value.strip().split("-")
    if len(parts) != 4 or parts[0] != "00":
        return None
    trace_id, span_id, flags = parts[1:]
    if len(trace_id) != 32 or len(span_id) != 16 or len(flags) != 2:
        return None
    try:
        int(trace_id, 16)
        int(span_id, 16)
        int(flags, 16)
    except ValueError:
        return None
    if trace_id == "0" * 32 or span_id == "0" * 16:
        return None
    return TraceContext(trace_id, span_id, bool(int(flags, 16) & 1))


def set_trace_context(context: TraceContext):
    return _TRACE_CONTEXT.set(context)


def reset_trace_context(token) -> None:
    _TRACE_CONTEXT.reset(token)


def current_trace_context() -> Optional[TraceContext]:
    return _TRACE_CONTEXT.get()


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        context = current_trace_context()
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if context is not None:
            payload.update({"trace_id": context.trace_id, "span_id": context.span_id})
        for name in ("service", "worker", "project_id", "job_id", "run_id"):
            value = getattr(record, name, None)
            if value is not None:
                payload[name] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, sort_keys=True)


def configure_json_logging(service: str, level: int = logging.INFO) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    logging.getLogger(service).propagate = True
