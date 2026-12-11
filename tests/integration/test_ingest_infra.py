"""The deployed ingest resources on Floci, read back through the AWS APIs.

Floci does not run mapped invocations concurrently and does not check the
Scheduler role's permissions (verified), so these tests assert the
configuration itself: what AWS will enforce.
"""

import json
import os
import urllib.parse
from typing import Any

import boto3
import pytest

pytestmark = pytest.mark.integration

PREFIX = os.environ.get("INFRA_PREFIX", "trialradar-local")
FUNCTION = f"{PREFIX}-ingest"
INGEST_ACTIONS = {
    "sqs:ChangeMessageVisibility",
    "sqs:DeleteMessage",
    "sqs:GetQueueAttributes",
    "sqs:ReceiveMessage",
    "sqs:SendMessage",
}


@pytest.fixture(scope="module")
def queue() -> dict[str, str]:
    sqs = boto3.client("sqs")
    url = sqs.get_queue_url(QueueName=f"{PREFIX}-ingest")["QueueUrl"]
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    dlq_url = sqs.get_queue_url(QueueName=f"{PREFIX}-ingest-dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])
    return {**attrs, "url": url, "dlq_arn": dlq_arn["Attributes"]["QueueArn"]}


def as_list(value: str | list[str]) -> list[str]:
    return [value] if isinstance(value, str) else list(value)


def statements(role: str) -> list[tuple[frozenset[str], frozenset[str], str]]:
    """(actions, resources, effect) of every statement of the role's only
    policy; the role must have no other inline or attached policy."""
    iam = boto3.client("iam")
    names = iam.list_role_policies(RoleName=role)["PolicyNames"]
    assert len(names) == 1, f"{role} has inline policies {names}"
    attached = iam.list_attached_role_policies(RoleName=role)["AttachedPolicies"]
    assert attached == [], f"{role} has managed policies {attached}"
    document: Any = iam.get_role_policy(RoleName=role, PolicyName=names[0])["PolicyDocument"]
    if isinstance(document, str):
        document = json.loads(urllib.parse.unquote(document))
    return [
        (frozenset(as_list(s["Action"])), frozenset(as_list(s["Resource"])), s["Effect"])
        for s in document["Statement"]
    ]


def log_group_arn(name: str) -> str:
    groups = boto3.client("logs").describe_log_groups(logGroupNamePrefix=name)["logGroups"]
    (group,) = [g for g in groups if g["logGroupName"] == name]
    return group["arn"].removesuffix(":*")


# Queue and mapping


def test_the_queue_retries_a_page_five_times_then_dead_letters_it(
    queue: dict[str, str],
) -> None:
    assert queue["VisibilityTimeout"] == "1080", "6 x the 180 s function timeout"
    redrive = json.loads(queue["RedrivePolicy"])
    assert int(redrive["maxReceiveCount"]) == 5
    assert redrive["deadLetterTargetArn"] == queue["dlq_arn"]


def test_the_mapping_reports_batch_item_failures_one_message_at_a_time(
    queue: dict[str, str],
) -> None:
    mappings = boto3.client("lambda").list_event_source_mappings(FunctionName=FUNCTION)[
        "EventSourceMappings"
    ]

    (mapping,) = mappings
    assert mapping["EventSourceArn"] == queue["QueueArn"]
    # Without it AWS ignores batchItemFailures and deletes failed messages.
    assert mapping["FunctionResponseTypes"] == ["ReportBatchItemFailures"]
    assert mapping["BatchSize"] == 1
    assert mapping["ScalingConfig"] == {"MaximumConcurrency": 2}
    assert mapping["State"] == "Enabled"


def test_the_function_may_send_to_its_own_trigger() -> None:
    config = boto3.client("lambda").get_function_recursion_config(FunctionName=FUNCTION)

    assert config["RecursiveLoop"] == "Allow"


def test_the_function_is_configured_for_the_page_chain(queue: dict[str, str]) -> None:
    config = boto3.client("lambda").get_function_configuration(FunctionName=FUNCTION)
    env = config["Environment"]["Variables"]

    assert config["Timeout"] == 180
    assert config["ImageConfigResponse"]["ImageConfig"]["Command"] == [
        "trialradar.handlers.ingest.handler"
    ]
    # Same queue; Floci answers http:// or https:// depending on how it was asked.
    path = urllib.parse.urlparse(env["TRIALRADAR_INGEST_QUEUE_URL"]).path
    assert path == urllib.parse.urlparse(queue["url"]).path
    assert env["TRIALRADAR_CATALOG_AUTO_START"] == "false", "off in envs/local.tfvars"


# Least privilege


def test_the_ingest_role_touches_only_its_queue_its_logs_and_sends_explanations(
    queue: dict[str, str],
) -> None:
    logs = f"{log_group_arn(f'/aws/lambda/{FUNCTION}')}:*"
    sqs = boto3.client("sqs")
    explain_url = sqs.get_queue_url(QueueName=f"{PREFIX}-explain")["QueueUrl"]
    explain = sqs.get_queue_attributes(QueueUrl=explain_url, AttributeNames=["QueueArn"])

    assert sorted(statements(f"{PREFIX}-ingest"), key=str) == sorted(
        [
            (frozenset({"logs:CreateLogStream", "logs:PutLogEvents"}), frozenset({logs}), "Allow"),
            (frozenset(INGEST_ACTIONS), frozenset({queue["QueueArn"]}), "Allow"),
            (
                frozenset({"sqs:SendMessage"}),
                frozenset({explain["Attributes"]["QueueArn"]}),
                "Allow",
            ),
        ],
        key=str,
    )


def test_the_api_role_may_send_to_the_ingest_queue_and_nothing_else_there(
    queue: dict[str, str],
) -> None:
    """A follow starts a first load and sends its page 0; the API never
    receives or deletes. Locally it may also auto-confirm sign-ups."""
    api = f"{PREFIX}-api"
    env = boto3.client("lambda").get_function_configuration(FunctionName=api)["Environment"]
    pool_id = env["Variables"]["TRIALRADAR_COGNITO_USER_POOL_ID"]
    pool_arn = boto3.client("cognito-idp").describe_user_pool(UserPoolId=pool_id)["UserPool"]["Arn"]
    logs = f"{log_group_arn(f'/aws/lambda/{api}')}:*"

    assert sorted(statements(api), key=str) == sorted(
        [
            (frozenset({"logs:CreateLogStream", "logs:PutLogEvents"}), frozenset({logs}), "Allow"),
            (frozenset({"sqs:SendMessage"}), frozenset({queue["QueueArn"]}), "Allow"),
            (frozenset({"cognito-idp:AdminConfirmSignUp"}), frozenset({pool_arn}), "Allow"),
        ],
        key=str,
    )


def test_the_api_function_knows_the_ingest_queue(queue: dict[str, str]) -> None:
    config = boto3.client("lambda").get_function_configuration(FunctionName=f"{PREFIX}-api")
    url = config["Environment"]["Variables"]["TRIALRADAR_INGEST_QUEUE_URL"]

    assert urllib.parse.urlparse(url).path == urllib.parse.urlparse(queue["url"]).path


def test_the_scheduler_role_may_only_send_to_the_ingest_queue(queue: dict[str, str]) -> None:
    role = boto3.client("iam").get_role(RoleName=f"{PREFIX}-scheduler")["Role"]
    trust = role["AssumeRolePolicyDocument"]
    if isinstance(trust, str):
        trust = json.loads(urllib.parse.unquote(trust))

    assert statements(f"{PREFIX}-scheduler") == [
        (frozenset({"sqs:SendMessage"}), frozenset({queue["QueueArn"]}), "Allow")
    ]
    (principal,) = [s["Principal"]["Service"] for s in trust["Statement"]]
    assert principal == "scheduler.amazonaws.com"


# Schedule


def test_the_daily_plan_is_sent_to_the_ingest_queue_at_six_utc(queue: dict[str, str]) -> None:
    schedule = boto3.client("scheduler").get_schedule(Name=f"{PREFIX}-daily-plan")
    role_arn = boto3.client("iam").get_role(RoleName=f"{PREFIX}-scheduler")["Role"]["Arn"]

    assert schedule["ScheduleExpression"] == "cron(0 6 * * ? *)"
    assert schedule["ScheduleExpressionTimezone"] == "UTC"
    assert schedule["State"] == "DISABLED", "off in envs/local.tfvars (make plan instead)"
    target = schedule["Target"]
    assert (target["Arn"], target["RoleArn"]) == (queue["QueueArn"], role_arn)
    assert json.loads(target["Input"]) == {"kind": "plan_daily"}
