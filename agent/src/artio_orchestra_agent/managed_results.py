import json

from artio_orchestra_agent.drivers import DriverResult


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
