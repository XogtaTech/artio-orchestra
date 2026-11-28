from __future__ import annotations

from airflow.sdk import DAG, task
from pendulum import datetime


with DAG(
    dag_id="artio_orchestra_generic",
    schedule=None,
    start_date=datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=100,
    params={"dispatch": {}},
    tags=["artio-orchestra", "generic"],
) as dag:

    @task
    def validate_dispatch(**context):
        dispatch = context["params"]["dispatch"]
        required = {
            "job_id",
            "runtime_type",
            "target_environment_ref",
            "execution_mode",
            "runtime_identity_ref",
            "extra_attributes_base64",
        }
        missing = sorted(required - set(dispatch))
        if missing:
            raise ValueError("dispatch is missing fields: {}".format(", ".join(missing)))
        return dispatch

    validate_dispatch()
