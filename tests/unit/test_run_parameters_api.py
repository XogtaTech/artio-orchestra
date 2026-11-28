from artio_orchestra_master.api import RunParametersInput
import pytest


def test_run_parameters_accept_identifiers_and_refuse_the_rest():
    assert RunParametersInput(parameters={"mode": "full", "as_of": "2026-09-02"}).parameters["mode"] == "full"
    with pytest.raises(ValueError):
        RunParametersInput(parameters={"not a name": "x"})
    with pytest.raises(ValueError):
        RunParametersInput(parameters={"mode": "x" * 1001})
