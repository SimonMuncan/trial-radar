"""Send a command to the ingest queue on Floci, as EventBridge Scheduler does.

Used by `make plan` (plan_daily) and `make catalog` (start_catalog):
python scripts/send_ingest_message.py QUEUE_URL plan_daily|start_catalog
The ingest Lambda picks the message up; follow it in its log group or in
sync_runs.
"""

import sys

import boto3

from trialradar.clients.ingest_queue import COMMANDS, Command, encode


def main() -> int:
    if len(sys.argv) != 3 or not sys.argv[1] or sys.argv[2] not in COMMANDS:
        print(
            "Usage: python scripts/send_ingest_message.py QUEUE_URL plan_daily|start_catalog\n"
            "(no queue URL: run make infra first)",
            file=sys.stderr,
        )
        return 2
    queue_url, kind = sys.argv[1], sys.argv[2]
    boto3.client("sqs").send_message(QueueUrl=queue_url, MessageBody=encode(Command(kind)))  # type: ignore[arg-type]
    print(f"OK    sent {kind} to {queue_url.rsplit('/', 1)[-1]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
