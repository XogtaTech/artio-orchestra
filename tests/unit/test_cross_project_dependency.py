"""A dependency that says it is not cross-project must not use another project.

`project_id` was honoured whatever `cross_project` said. Validation checked
that the named job existed in *this* project and never looked at the project
the dependency named, and the scheduler then evaluated the dependency against
that other project anyway. A schedule declared to stay inside its own project
waited on, and was released by, a project it had said nothing about — and the
declaration is what an operator reasons with.
"""

import pytest

from artio_orchestra_core import DependencyCondition, JobDependency
from artio_orchestra_master.project_registry import PostgresProjectRegistry
from artio_orchestra_master import MasterScheduler


def _project_of(dependency, scheduled):
    return MasterScheduler._dependency_project(dependency, scheduled)


class _Job:
    def __init__(self, project_id):
        self.project_id = project_id


class _Scheduled:
    def __init__(self, project_id):
        self.job = _Job(project_id)


def test_a_foreign_project_is_ignored_unless_the_dependency_is_cross_project():
    scheduled = _Scheduled("finance")
    dependency = JobDependency(
        job_id="upstream",
        project_id="risk",
        cross_project=False,
        condition=DependencyCondition.SUCCESS,
    )
    assert _project_of(dependency, scheduled) == "finance"


def test_a_cross_project_dependency_still_uses_the_project_it_names():
    scheduled = _Scheduled("finance")
    dependency = JobDependency(
        job_id="upstream",
        project_id="risk",
        cross_project=True,
        condition=DependencyCondition.SUCCESS,
    )
    assert _project_of(dependency, scheduled) == "risk"


def test_a_dependency_naming_no_project_stays_local():
    """JobDependency already refuses cross_project without a project_id, so
    the only remaining shape is a plain local dependency."""
    scheduled = _Scheduled("finance")
    dependency = JobDependency(
        job_id="upstream",
        cross_project=False,
        condition=DependencyCondition.SUCCESS,
    )
    assert _project_of(dependency, scheduled) == "finance"


def test_validation_refuses_a_foreign_project_without_the_flag(postgres_dsn):
    """The other half: such a schedule can no longer be stored at all.

    Ignoring the stray project id at evaluation time keeps an already-stored
    schedule behaving as it was declared; refusing it here stops another one
    being written.
    """
    from artio_orchestra_master.api import DependencyInput, ScheduleInput, _scheduled_job

    payload = ScheduleInput(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        dependencies=[
            DependencyInput(
                condition=DependencyCondition.SUCCESS,
                job_id="upstream",
                project_id="risk",
                cross_project=False,
            )
        ],
    )
    with pytest.raises(ValueError, match="not marked cross_project"):
        _scheduled_job(payload, "finance", "downstream", registry=None,
                       projects=PostgresProjectRegistry(postgres_dsn))


class _State:
    """Just enough scheduler state to answer one lookup."""

    def __init__(self, outputs):
        self.outcome_outputs = outputs


class _ScheduledWithDeps(_Scheduled):
    def __init__(self, project_id, dependencies):
        super().__init__(project_id)
        self.dependencies = dependencies


def test_parameters_are_inherited_from_the_project_the_dependency_is_evaluated_in():
    """Evaluation and inheritance have to resolve the project the same way.

    They did not. The dependency was waited on in its own project, correctly,
    and its parameters were then read from the foreign one — so a job released
    by finance took risk's business date. New submissions naming a foreign
    project without cross_project are refused at the API, but a schedule
    stored before that check is still read here, which is exactly the
    compatibility path this matters on.
    """
    dependency = JobDependency(
        job_id="upstream",
        project_id="risk",
        cross_project=False,
        condition=DependencyCondition.SUCCESS,
    )
    scheduled = _ScheduledWithDeps("finance", [dependency])
    state = _State(
        {
            ("finance", "upstream"): {"param.business_date": "2026-09-08"},
            ("risk", "upstream"): {"param.business_date": "1999-01-01"},
        }
    )

    inherited = MasterScheduler.inherited_parameters(scheduled, state)
    assert inherited["inherited.param.business_date"] == "2026-09-08", (
        "the parameters came from the project the dependency was not evaluated in"
    )


def test_a_declared_cross_project_dependency_still_inherits_across():
    """The other direction: a dependency that says it is cross-project means
    it, and its parameters come from the project it names."""
    dependency = JobDependency(
        job_id="upstream",
        project_id="risk",
        cross_project=True,
        condition=DependencyCondition.SUCCESS,
    )
    scheduled = _ScheduledWithDeps("finance", [dependency])
    state = _State(
        {
            ("finance", "upstream"): {"param.business_date": "2026-09-08"},
            ("risk", "upstream"): {"param.business_date": "2026-09-07"},
        }
    )

    inherited = MasterScheduler.inherited_parameters(scheduled, state)
    assert inherited["inherited.param.business_date"] == "2026-09-07"
