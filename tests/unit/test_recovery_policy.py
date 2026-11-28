from dataclasses import replace

import pytest

from artio_orchestra_core import ActionType, OutcomeStatus
from artio_orchestra_master.recovery_policy import RecoveryPolicy

from test_actions import outcome


def test_policy_compiles_all_recovery_actions() -> None:
    policy = RecoveryPolicy.parse({
        "restart": True,
        "partialRerun": True,
        "restartExitCodes": [75],
        "restartErrorContains": ["timeout"],
        "compensatingJobId": "rollback-ledger",
        "escalationChannels": ["pagerduty:finance", "slack:finance-ops"],
    })
    failed = replace(
        outcome(OutcomeStatus.FAILED),
        exit_code=75,
        error="warehouse socket TIMEOUT",
    )

    actions = policy.actions_for(failed)

    assert [action.action_type for action in actions] == [
        ActionType.RERUN,
        ActionType.FORCE_DOWNSTREAM,
        ActionType.NOTIFY,
        ActionType.NOTIFY,
    ]
    assert actions[0].parameters["rerun_scope"] == "partial"
    assert actions[1].parameters["job_id"] == "rollback-ledger"
    assert actions[2].parameters["channel"] == "pagerduty:finance"


def test_restart_conditions_must_all_match() -> None:
    policy = RecoveryPolicy.parse({
        "restart": True,
        "restartExitCodes": [75],
        "restartErrorContains": ["timeout"],
    })

    wrong_exit = replace(outcome(OutcomeStatus.FAILED), exit_code=1, error="timeout")
    wrong_error = replace(outcome(OutcomeStatus.FAILED), exit_code=75, error="permission denied")

    assert policy.actions_for(wrong_exit) == ()
    assert policy.actions_for(wrong_error) == ()


def test_success_never_triggers_failure_recovery() -> None:
    policy = RecoveryPolicy.parse({
        "restart": True,
        "compensatingJobId": "rollback-ledger",
        "escalationChannels": ["ops"],
    })

    assert policy.actions_for(outcome(OutcomeStatus.SUCCESS)) == ()


def test_policy_has_stable_json_round_trip() -> None:
    policy = RecoveryPolicy.parse({
        "restart": True,
        "partialRerun": False,
        "restartExitCodes": [1, 75],
        "escalationChannels": ["ops"],
    })

    assert RecoveryPolicy.from_bytes(policy.to_bytes()) == policy


def test_partial_rerun_requires_restart() -> None:
    with pytest.raises(ValueError, match="requires restart"):
        RecoveryPolicy.parse({"partialRerun": True})


def test_unknown_policy_fields_fail_closed() -> None:
    with pytest.raises(ValueError, match="unknown recovery policy"):
        RecoveryPolicy.parse({"restart": True, "runArbitraryCode": True})
