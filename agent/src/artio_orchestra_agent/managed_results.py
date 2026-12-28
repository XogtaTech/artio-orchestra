import json
import logging

from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_kafka.outage import is_outage

LOGGER = logging.getLogger(__name__)


def encode_result(result: DriverResult) -> str:
    return json.dumps(
        {
            "exit_code": result.exit_code,
            "outputs": result.outputs,
            "error": result.error,
        },
        separators=(",", ":"),
        sort_keys=True,
    )


def decode_result(raw: str) -> DriverResult:
    value = json.loads(raw)
    return DriverResult(
        exit_code=int(value["exit_code"]),
        outputs={str(k): str(v) for k, v in value["outputs"].items()},
        error=value["error"],
    )


def store_result(store, handle: str, result: DriverResult) -> None:
    """Keep the result of a call that has been made. If the database is away,
    only this process has it: to raise would have the call made again."""
    if store is None:
        return
    try:
        store.put(handle, result)
    except Exception as error:
        if not is_outage(error):
            raise
        LOGGER.warning("the result of a managed call is not stored (%s): it is lost if this process ends before "
                       "it is reported", type(error).__name__)
