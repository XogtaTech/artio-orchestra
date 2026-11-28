import json
import logging

from artio_orchestra_core.observability import (
    JsonLogFormatter,
    TraceContext,
    current_trace_context,
    new_trace_context,
    parse_traceparent,
    reset_trace_context,
    set_trace_context,
)


def test_traceparent_parsing_preserves_trace_and_sampling() -> None:
    context = parse_traceparent(
        "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
    )

    assert context == TraceContext(
        "0123456789abcdef0123456789abcdef", "0123456789abcdef", True
    )
    child = new_trace_context(context.traceparent)
    assert child.trace_id == context.trace_id
    assert child.span_id != context.span_id


def test_trace_context_rejects_malformed_headers() -> None:
    assert parse_traceparent(None) is None
    assert parse_traceparent("not-a-trace") is None
    assert parse_traceparent("00-00000000000000000000000000000000-0123456789abcdef-01") is None


def test_json_log_formatter_includes_trace_and_structured_fields() -> None:
    context = TraceContext("a" * 32, "b" * 16)
    token = set_trace_context(context)
    try:
        record = logging.LogRecord(
            "artio-orchestra.test", logging.INFO, __file__, 1, "dispatch accepted", (), None
        )
        record.service = "master"
        record.worker = "scheduler"
        record.project_id = "finance"
        payload = json.loads(JsonLogFormatter().format(record))
    finally:
        reset_trace_context(token)

    assert current_trace_context() is None
    assert payload["trace_id"] == "a" * 32
    assert payload["span_id"] == "b" * 16
    assert payload["worker"] == "scheduler"