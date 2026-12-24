"""What a source scheduler's automatic reruns become."""

from typing import Tuple

from artio_orchestra_master.recovery_policy import RecoveryPolicy


def recovery_for(job_id: str, setting: str, reruns: int) -> Tuple[RecoveryPolicy, Tuple[str, ...]]:
    """The recovery policy for a job its scheduler reran this many times, and
    what an operator should know about it. Orchestra retries a failed run once."""
    if reruns < 0:
        raise ValueError("{}: {} must not be negative".format(job_id, setting))
    if reruns == 0:
        return RecoveryPolicy(), ()
    return RecoveryPolicy(restart=True), (
        "{}: {} is {}; imported as recovery_policy.restart, which retries a failed run once".format(
            job_id, setting, reruns),
    )
