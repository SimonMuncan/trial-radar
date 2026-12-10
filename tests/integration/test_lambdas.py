"""The deployed api and migrate Lambdas on Floci, invoked directly (no gateway).

Needs `make up`, `make infra` and `make migrate`. Proves the image, handler
commands, environment, IAM policies and network: the api Lambda reaches
Cognito (Floci) and PostgreSQL from its own container.
"""

import base64
import contextlib
import json
import os
import uuid
from collections.abc import Iterator
from typing import Any

import boto3
import pytest

from trialradar.config import get_settings

pytestmark = pytest.mark.integration

PREFIX = os.environ.get("INFRA_PREFIX", "trialradar-local")
API_FUNCTION = f"{PREFIX}-api"
MIGRATE_FUNCTION = f"{PREFIX}-migrate"
PASSWORD = "Correct-horse-1"


def http_event(
    method: str, path: str, body: dict[str, Any] | None = None, token: str | None = None
) -> dict[str, Any]:
    """An API Gateway HTTP API (payload 2.0) event, as the gateway sends it."""
    headers = {"host": "lambda.test", "content-type": "application/json"}
    if token:
        headers["authorization"] = f"Bearer {token}"
    return {
        "version": "2.0",
        "routeKey": "$default",
        "rawPath": path,
        "rawQueryString": "",
        "headers": headers,
        "body": json.dumps(body) if body is not None else None,
        "isBase64Encoded": False,
        "requestContext": {
            "http": {
                "method": method,
                "path": path,
                "protocol": "HTTP/1.1",
                "sourceIp": "127.0.0.1",
                "userAgent": "pytest",
            },
            "stage": "$default",
            "requestId": str(uuid.uuid4()),
            "accountId": "000000000000",
            "apiId": "local",
            "domainName": "lambda.test",
            "timeEpoch": 0,
        },
    }


def invoke(function: str, payload: dict[str, Any]) -> Any:
    response = boto3.client("lambda").invoke(
        FunctionName=function, Payload=json.dumps(payload).encode()
    )
    assert "FunctionError" not in response, response["Payload"].read()
    return json.loads(response["Payload"].read())


def call_api(method: str, path: str, **kwargs: Any) -> tuple[int, Any]:
    result = invoke(API_FUNCTION, http_event(method, path, **kwargs))
    body = json.loads(result["body"]) if result.get("body") else None
    return result["statusCode"], body


def call_api_with_log(method: str, path: str, **kwargs: Any) -> tuple[Any, list[dict[str, Any]]]:
    """The response body and the invocation's log lines, each parsed as JSON."""
    response = boto3.client("lambda").invoke(
        FunctionName=API_FUNCTION,
        Payload=json.dumps(http_event(method, path, **kwargs)).encode(),
        LogType="Tail",
    )
    assert "FunctionError" not in response
    result = json.loads(response["Payload"].read())
    tail = base64.b64decode(response["LogResult"]).decode().splitlines()
    lines = [json.loads(line) for line in tail if line.strip()]  # fails on any non-JSON line
    return json.loads(result["body"]), lines


def access_line(lines: list[dict[str, Any]]) -> dict[str, Any]:
    [line] = [entry for entry in lines if entry.get("logger") == "trialradar.access"]
    return line


@pytest.fixture
def email() -> Iterator[str]:
    address = f"lambda-{uuid.uuid4().hex[:8]}@example.com"
    yield address
    cognito = boto3.client("cognito-idp")
    with contextlib.suppress(cognito.exceptions.UserNotFoundException):
        cognito.admin_delete_user(UserPoolId=get_settings().cognito_user_pool_id, Username=address)


def test_migrate_lambda_reports_the_head_revision_and_seeds_presets() -> None:
    from trialradar.bundles.presets import PRESETS
    from trialradar.db.migrate import head_revision

    result = invoke(MIGRATE_FUNCTION, {})

    assert result["status"] == "ok"
    assert result["revision"] == head_revision()
    # All presets on a fresh database, none once they exist (insert-only seed).
    assert result["bundles_seeded"] in {0, len(PRESETS)}


def test_api_lambda_serves_health() -> None:
    assert call_api("GET", "/health") == (200, {"status": "ok"})


def test_api_lambda_signs_up_logs_in_and_reads_the_database(email: str) -> None:
    """Sign-up uses AdminConfirmSignUp (IAM policy); /auth/me writes PostgreSQL."""
    status, signup = call_api("POST", "/auth/signup", body={"email": email, "password": PASSWORD})
    assert status == 201, signup
    assert signup["confirmed"] is True

    status, tokens = call_api("POST", "/auth/login", body={"email": email, "password": PASSWORD})
    assert status == 200, tokens

    me, lines = call_api_with_log("GET", "/auth/me", token=tokens["access_token"])
    assert me["sub"] == signup["user_sub"]

    line = access_line(lines)
    assert (line["route"], line["status"], line["user_id"]) == ("/auth/me", 200, me["id"])
    assert me["sub"] not in json.dumps(lines)
    assert email not in json.dumps(lines)


def test_api_lambda_rejects_requests_without_token() -> None:
    status, body = call_api("GET", "/auth/me")

    assert status == 401
    assert body == {"detail": "Missing bearer token."}


def test_migrate_lambda_never_runs_twice_at_once() -> None:
    concurrency = boto3.client("lambda").get_function_concurrency(FunctionName=MIGRATE_FUNCTION)

    assert concurrency["ReservedConcurrentExecutions"] == 1


def test_api_lambda_logs_one_json_access_line_per_request() -> None:
    _, lines = call_api_with_log("GET", "/health")

    line = access_line(lines)
    assert line["level"] == "INFO"
    assert (line["method"], line["route"], line["status"]) == ("GET", "/health", 200)
    assert line["requestId"]  # added by the Lambda runtime
    assert line["api_request_id"]  # API Gateway's id from the event
    assert "user_id" not in line  # unauthenticated; the runtime drops null fields
