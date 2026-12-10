"""End-to-end smoke test of the local AWS-emulated stack (run via `make doctor`).

Covers the building blocks the project relies on:
    S3 upload -> S3 event notification -> SQS, DynamoDB, Secrets Manager,
    SES (with local mailbox), Bedrock Runtime Converse, S3 Vectors,
    Ollama embeddings, Postgres, and the resources provisioned by `make infra`.

Every check uses uniquely named resources, so runs never collide.
Checks whose dependency is not running are reported as SKIP, not FAIL.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import time
import uuid
from collections.abc import Callable

import boto3
import requests
from botocore.exceptions import ClientError

ENDPOINT = os.environ.setdefault("AWS_ENDPOINT_URL", "http://localhost:4566")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("AWS_DEFAULT_REGION", "eu-central-1")

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://localhost:11434")
OLLAMA_EMBED_MODEL = os.environ.get("OLLAMA_EMBED_MODEL", "nomic-embed-text")
INFRA_PREFIX = os.environ.get("INFRA_PREFIX", "trialradar-local")
POSTGRES_ADDR = (
    os.environ.get("POSTGRES_HOST", "localhost"),
    int(os.environ.get("POSTGRES_PORT", "5432")),
)

RUN = uuid.uuid4().hex[:8]


class Skip(Exception):
    """Raised when a check's dependency is not running."""


Check = Callable[[], str]
checks: list[tuple[str, Check]] = []


def check(name: str) -> Callable[[Check], Check]:
    def register(fn: Check) -> Check:
        checks.append((name, fn))
        return fn

    return register


@check("S3 -> SQS event notification")
def s3_to_sqs() -> str:
    s3, sqs = boto3.client("s3"), boto3.client("sqs")
    bucket, queue = f"smoke-ingest-{RUN}", f"smoke-ingest-events-{RUN}"
    s3.create_bucket(
        Bucket=bucket,
        CreateBucketConfiguration={"LocationConstraint": os.environ["AWS_DEFAULT_REGION"]},
    )
    queue_url = sqs.create_queue(QueueName=queue)["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    s3.put_bucket_notification_configuration(
        Bucket=bucket,
        NotificationConfiguration={
            "QueueConfigurations": [{"QueueArn": queue_arn, "Events": ["s3:ObjectCreated:*"]}]
        },
    )
    s3.put_object(Bucket=bucket, Key="raw/doc-1.json", Body=b'{"text": "hello"}')

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        for msg in sqs.receive_message(QueueUrl=queue_url, WaitTimeSeconds=2).get("Messages", []):
            for record in json.loads(msg["Body"]).get("Records", []):  # skips s3:TestEvent
                if record["s3"]["object"]["key"] == "raw/doc-1.json":
                    return "event received for raw/doc-1.json"
    raise TimeoutError("no ObjectCreated event within 10s")


@check("DynamoDB put/get")
def dynamodb() -> str:
    ddb = boto3.client("dynamodb")
    table = f"smoke-documents-{RUN}"
    ddb.create_table(
        TableName=table,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    ddb.get_waiter("table_exists").wait(TableName=table)
    ddb.put_item(TableName=table, Item={"pk": {"S": "doc-1"}, "status": {"S": "INGESTED"}})
    item = ddb.get_item(TableName=table, Key={"pk": {"S": "doc-1"}})["Item"]
    assert item["status"]["S"] == "INGESTED"
    return "round-trip ok"


@check("Secrets Manager")
def secrets() -> str:
    sm = boto3.client("secretsmanager")
    name = f"smoke/signing-key-{RUN}"
    sm.create_secret(Name=name, SecretString=json.dumps({"kid": "k1"}))
    assert json.loads(sm.get_secret_value(SecretId=name)["SecretString"])["kid"] == "k1"
    return "secret stored and read"


@check("SES send + local mailbox")
def ses() -> str:
    client = boto3.client("ses")
    sender = f"noreply-{RUN}@example.local"
    client.verify_email_identity(EmailAddress=sender)
    client.send_email(
        Source=sender,
        Destination={"ToAddresses": ["user@example.local"]},
        Message={
            "Subject": {"Data": "Verify your account"},
            "Body": {"Text": {"Data": "token=abc"}},
        },
    )
    resp = requests.get(f"{ENDPOINT}/_aws/ses", params={"email": sender}, timeout=5)
    resp.raise_for_status()
    return f"mailbox returned {len(resp.text)} bytes"


@check("Bedrock Runtime Converse")
def bedrock() -> str:
    out = boto3.client("bedrock-runtime").converse(
        modelId="anthropic.claude-3-haiku-20240307-v1:0",
        messages=[{"role": "user", "content": [{"text": "Say hi"}]}],
    )
    return f"reply: {out['output']['message']['content'][0]['text'][:60]!r}"


@check("S3 Vectors similarity query")
def s3_vectors() -> str:
    sv = boto3.client("s3vectors")
    bucket, index = f"smoke-vectors-{RUN}", "embeddings"
    sv.create_vector_bucket(vectorBucketName=bucket)
    sv.create_index(
        vectorBucketName=bucket,
        indexName=index,
        dataType="float32",
        dimension=3,
        distanceMetric="cosine",
    )
    sv.put_vectors(
        vectorBucketName=bucket,
        indexName=index,
        vectors=[
            {"key": "cats", "data": {"float32": [1.0, 0.0, 0.0]}},
            {"key": "dogs", "data": {"float32": [0.9, 0.1, 0.0]}},
            {"key": "tax", "data": {"float32": [0.0, 0.0, 1.0]}},
        ],
    )
    hits = sv.query_vectors(
        vectorBucketName=bucket,
        indexName=index,
        queryVector={"float32": [1.0, 0.05, 0.0]},
        topK=2,
        returnDistance=True,
    )["vectors"]
    keys = [h["key"] for h in hits]
    assert "tax" not in keys, keys
    return f"top-2: {keys}"


@check("Ollama embeddings")
def ollama_embeddings() -> str:
    try:
        requests.get(f"{OLLAMA_URL}/api/version", timeout=2).raise_for_status()
    except requests.RequestException as exc:
        raise Skip("Ollama not running (make up-llm)") from exc
    resp = requests.post(
        f"{OLLAMA_URL}/api/embed",
        json={"model": OLLAMA_EMBED_MODEL, "input": ["hello"]},
        timeout=120,
    )
    resp.raise_for_status()
    return f"{OLLAMA_EMBED_MODEL}: {len(resp.json()['embeddings'][0])} dims"


@check("Postgres reachable")
def postgres() -> str:
    try:
        with socket.create_connection(POSTGRES_ADDR, timeout=2):
            return f"{POSTGRES_ADDR[0]}:{POSTGRES_ADDR[1]} accepting connections"
    except OSError as exc:
        raise Skip("Postgres not running (make up)") from exc


@check("Infra provisioned")
def infra() -> str:
    queue, function = f"{INFRA_PREFIX}-ingest", f"{INFRA_PREFIX}-ingest"
    try:
        boto3.client("sqs").get_queue_url(QueueName=queue)
        boto3.client("lambda").get_function(FunctionName=function)
    except ClientError as exc:
        raise Skip("resources missing (make infra)") from exc
    return f"queue {queue}, function {function}"


def main() -> int:
    width = max(len(name) for name, _ in checks)
    failed = False
    for name, fn in checks:
        try:
            status, detail = "PASS", fn()
        except Skip as exc:
            status, detail = "SKIP", str(exc)
        except Exception as exc:
            status, detail, failed = "FAIL", f"{type(exc).__name__}: {exc}", True
        print(f"{status}  {name.ljust(width)}  {detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
