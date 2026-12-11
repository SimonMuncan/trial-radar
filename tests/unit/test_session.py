import pytest

from trialradar.db import session


@pytest.mark.parametrize("on_lambda", [False, True])
def test_database_errors_never_carry_their_parameters(
    monkeypatch: pytest.MonkeyPatch, on_lambda: bool
) -> None:
    if on_lambda:
        monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "trialradar-local-ingest")
    else:
        monkeypatch.delenv("AWS_LAMBDA_FUNCTION_NAME", raising=False)
    session.get_engine.cache_clear()
    try:
        assert session.get_engine().sync_engine.hide_parameters
    finally:
        session.get_engine.cache_clear()
