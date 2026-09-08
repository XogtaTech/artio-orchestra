"""A dependency that says it is not cross-project must not use another project.

`project_id` was honoured whatever `cross_project` said. Validation checked
that the named job existed in *this* project and never looked at the project
the dependency named, and the scheduler then evaluated the dependency against
that other project anyway. A schedule declared to stay inside its own project
waited on, and was released by, a project it had said nothing about — and the
declaration is what an operator reasons with.
"""

from datetime import datetime, timezone

import pytest

from raaga_core import DependencyCondition, JobDependency
from raaga_master import MasterScheduler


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


def test_validation_refuses_a_foreign_project_without_the_flag():
    """The other half: such a schedule can no longer be stored at all.

    Ignoring the stray project id at evaluation time keeps an already-stored
    schedule behaving as it was declared; refusing it here stops another one
    being written.
    """
    from raaga_master.api import DependencyInput, ScheduleInput, _scheduled_job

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
        _scheduled_job(payload, "finance", "downstream", registry=None)
