from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    ArtifactReference,
    ChildHeartbeat,
    CancelExecution,
    ContractCodec,
    DeadLetter,
    DependencyCondition,
    DigestAlgorithm,
    Envelope,
    EvidenceEvent,
    EvidenceStatus,
    ExecutionMode,
    JobDependency,
    JobAction,
    LaunchSpec,
    MessageType,
    Outcome,
    OutcomeStatus,
    OperationType,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)


REPOSITORY_ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 28, 12, 30, tzinfo=timezone.utc)


def envelope(message_type: MessageType, tail: bytes = b"") -> Envelope:
    return Envelope(
        message_id=str(uuid4()),
        correlation_id=str(uuid4()),
        message_type=message_type,
        timestamp=NOW,
        source="master.scheduler",
        target="agent.finance",
        project_id="finance",
        tenant_id="xogta",
        extra_attributes=tail,
    )


def dispatch(tail: bytes = b"") -> WorkDispatch:
    return WorkDispatch(
        envelope=envelope(MessageType.WORK_DISPATCH, tail),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        priority=80,
        retries=2,
        timeout_seconds=1800,
        dependencies=[
            JobDependency(
                job_id="extract-ledger",
                condition=DependencyCondition.SUCCESS,
                exit_codes=[0],
                lookback_seconds=86400,
            )
        ],
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:2026.07",
            command=["python", "-m", "ledger"],
            env={"ARTIO_ORCHESTRA_RUN_MODE": "scheduled"},
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME,
            triggered_at=NOW,
            scheduled_for=NOW,
            details={"calendar": "us-business-days"},
        ),
        earliest_start=NOW - timedelta(minutes=5),
        latest_start=NOW + timedelta(minutes=15),
    )


def test_work_dispatch_round_trip_preserves_opaque_tail() -> None:
    opaque_tail = b'\x00\xff{"custom_parameter":{"nested":true}}'
    codec = ContractCodec(REPOSITORY_ROOT)

    decoded = codec.decode_dispatch(codec.encode(dispatch(opaque_tail)))

    assert decoded == dispatch_with_envelope(decoded.envelope, opaque_tail)
    assert decoded.envelope.extra_attributes is opaque_tail or decoded.envelope.extra_attributes == opaque_tail


def test_schedule_instance_and_attempt_identity_are_deterministic() -> None:
    value = dispatch()
    replay = WorkDispatch(**value.__dict__)

    assert replay.schedule_instance_id == value.schedule_instance_id
    assert replay.attempt_id == value.attempt_id
    assert value.schedule_instance_id != value.envelope.message_id


@pytest.mark.parametrize("runtime_type", [RuntimeType.DATAPROC, RuntimeType.AZURE_SYNAPSE])
def test_managed_spark_runtime_round_trips(runtime_type) -> None:
    value = dispatch()
    value = replace(
        value,
        launch_spec=replace(
            value.launch_spec,
            runtime_type=runtime_type,
            execution_mode=ExecutionMode.REMOTE,
            image=None,
            target_ref={"provider_contract": "configured"},
        ),
    )

    codec = ContractCodec(REPOSITORY_ROOT)

    assert codec.decode_dispatch(codec.encode(value)) == value


def test_rerun_details_round_trip_preserves_action_provenance() -> None:
    value = dispatch()
    rerun = WorkDispatch(
        **{
            **value.__dict__,
            "trigger_context": TriggerContext(
                trigger_type=TriggerType.EVENT,
                triggered_at=NOW,
                details={
                    "action_type": "RERUN",
                    "origin_run_id": "run-1",
                    "origin_correlation_id": "correlation-1",
                },
            ),
        }
    )

    decoded = ContractCodec(REPOSITORY_ROOT).decode_dispatch(
        ContractCodec(REPOSITORY_ROOT).encode(rerun)
    )

    assert decoded.trigger_context == rerun.trigger_context


def test_outcome_round_trip_correlates_and_preserves_tail() -> None:
    opaque_tail = b'{"job_owned_result":42}'
    codec = ContractCodec(REPOSITORY_ROOT)
    result = Outcome(
        envelope=envelope(MessageType.OUTCOME_FINAL, opaque_tail),
        job_id="daily-ledger",
        run_id="scheduled__2026-07-28T12:30:00Z",
        status=OutcomeStatus.SUCCESS,
        started_at=NOW,
        ended_at=NOW + timedelta(seconds=12),
        duration_ms=12000,
        metrics={"rows": 2400.0},
        artifact_refs=["s3://finance/ledger/2026-07-28.parquet"],
        downstream_signals=["ledger.ready"],
    )

    decoded = codec.decode_outcome(codec.encode(result))

    assert decoded == result
    assert decoded.envelope.extra_attributes == opaque_tail


def test_child_heartbeat_round_trip_contains_deployment_state() -> None:
    value = ChildHeartbeat(
        envelope=envelope(MessageType.CHILD_HEARTBEAT),
        child_airflow_ref="finance-child",
        airflow_version="3.2.2",
        executor="KubernetesExecutor",
        triggerer_enabled=True,
        generic_dag_version="1.0.0",
    )

    decoded = ContractCodec(REPOSITORY_ROOT).decode_heartbeat(
        ContractCodec(REPOSITORY_ROOT).encode(value)
    )

    assert decoded == value
    assert decoded.envelope.extra_attributes == b""


def test_cancel_execution_round_trip_targets_original_dispatch() -> None:
    value = CancelExecution(
        command_id=str(uuid4()),
        target_message_id=str(uuid4()),
        tenant_id="xogta",
        project_id="finance",
        target_agent_id="finance-agent-a",
        job_id="daily-ledger",
        run_id="run-1",
        requested_by="alice",
        requested_at=NOW,
        reason="operator request",
    )
    codec = ContractCodec(REPOSITORY_ROOT)

    assert codec.decode_cancellation(codec.encode(value)) == value


def test_dead_letter_round_trip_preserves_source_record_for_replay() -> None:
    value = DeadLetter(
        dead_letter_id=str(uuid4()),
        tenant_id="xogta",
        source_topic="artio-orchestra.xogta.finance.work.dispatch",
        source_key="finance",
        source_partition=2,
        source_offset=41,
        consumer_group="artio-orchestra-agent-finance-agent-a",
        failed_at=NOW,
        error_type="ValueError",
        error_message="invalid dispatch target",
        payload=b"\x00\xffinvalid-avro",
    )
    codec = ContractCodec(REPOSITORY_ROOT)

    assert codec.decode_dead_letter(codec.encode(value)) == value


def test_governance_artifact_and_evidence_round_trip() -> None:
    codec = ContractCodec(REPOSITORY_ROOT)
    artifact = ArtifactReference(
        artifact_id="manifest-1",
        tenant_id="xogta",
        project_id="finance",
        kind="parquet_manifest",
        uri="s3://evidence/manifest-1.json",
        media_type="application/json",
        digest_algorithm=DigestAlgorithm.SHA256,
        digest_value="abc",
        producer_run_id="run-1",
        retention_class="audit-7y",
        created_at=NOW,
    )
    evidence = EvidenceEvent(
        event_id="event-1",
        tenant_id="xogta",
        project_id="finance",
        correlation_id="correlation-1",
        component_name="pullparq",
        component_version="0.1.0",
        container_image_digest="sha256:" + "a" * 64,
        native_run_id="run-1",
        environment_id="onprem-prod",
        identity_audit_handle="sha256:identity",
        operation_type=OperationType.EXTRACT,
        status=EvidenceStatus.SUCCEEDED,
        output_artifact_ids=["manifest-1"],
        native_manifest_artifact_id="manifest-1",
        occurred_at=NOW,
    )

    assert codec.decode_artifact(codec.encode(artifact)) == artifact
    assert codec.decode_evidence(codec.encode(evidence)) == evidence


def test_standard_fields_reject_invalid_combinations() -> None:
    with pytest.raises(ValueError, match="WORK_DISPATCH"):
        WorkDispatch(
            envelope=envelope(MessageType.OUTCOME_FINAL),
            child_airflow_ref="finance-child",
            environment="production",
            job_id="daily-ledger",
            job_type="batch",
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType.PYTHON,
                target_environment_ref="prod-eks",
                execution_mode=ExecutionMode.LOCAL_POD,
                image="registry.example/ledger:latest",
            ),
            trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=NOW),
        )


@pytest.mark.parametrize(
    ("guards", "message"),
    [
        (
            {
                "earliest_start": NOW + timedelta(minutes=30),
                "latest_start": NOW + timedelta(minutes=30),
                "must_complete_by": NOW + timedelta(minutes=30),
            },
            "earliest_start must precede must_complete_by",
        ),
        (
            {"latest_start": NOW + timedelta(minutes=30), "must_complete_by": NOW + timedelta(minutes=30)},
            "latest_start must precede must_complete_by",
        ),
    ],
)
def test_work_dispatch_rejects_start_guards_at_completion_deadline(guards, message) -> None:
    value = dispatch()

    with pytest.raises(ValueError, match=message):
        WorkDispatch(**{**value.__dict__, **guards})


@pytest.mark.parametrize(
    ("action_type", "parameter"),
    [
        (ActionType.SET_SIGNAL, "signal"),
        (ActionType.NOTIFY, "channel"),
        (ActionType.FORCE_DOWNSTREAM, "job_id"),
    ],
)
def test_job_actions_require_standard_parameters(action_type, parameter) -> None:
    with pytest.raises(ValueError, match="requires {} parameter".format(parameter)):
        JobAction(ActionEvent.SUCCESS, action_type, {parameter: " "})


def test_rerun_action_requires_no_parameters() -> None:
    assert JobAction(ActionEvent.FAILURE, ActionType.RERUN).parameters == {}


def test_extra_attributes_accepts_only_bytes() -> None:
    with pytest.raises(TypeError, match="opaque bytes"):
        envelope(MessageType.WORK_DISPATCH, {"platform_must_not_parse": True})  # type: ignore[arg-type]


def dispatch_with_envelope(current_envelope: Envelope, tail: bytes) -> WorkDispatch:
    expected = dispatch(tail)
    return WorkDispatch(
        **{
            **expected.__dict__,
            "envelope": current_envelope,
            "schedule_instance_id": "",
            "attempt_id": "",
        }
    )
