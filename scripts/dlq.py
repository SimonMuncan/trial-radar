"""Inspect or redrive the ingest dead-letter queue (make dlq, make dlq-redrive).

python scripts/dlq.py peek|redrive DLQ_URL INGEST_QUEUE_URL

peek shows the depth and, per message, only its kind and sync_run_id; message
bodies are never printed. redrive moves every message back to the ingest queue.
"""

import sys
from collections import Counter

import boto3

from trialradar.clients.dead_letters import SqsDeadLetters


def main() -> int:
    if len(sys.argv) != 4 or sys.argv[1] not in ("peek", "redrive") or not all(sys.argv[2:]):
        print(
            "Usage: python scripts/dlq.py peek|redrive DLQ_URL INGEST_QUEUE_URL\n"
            "(no queue URLs: run make infra first)",
            file=sys.stderr,
        )
        return 2
    command, dlq_url, ingest_url = sys.argv[1:]
    letters = SqsDeadLetters(boto3.client("sqs"), dlq_url, ingest_url)
    if command == "redrive":
        print(f"OK    moved {letters.redrive()} message(s) back to the ingest queue")
        return 0
    print(f"Dead letters: {letters.depth()}")
    peeked = letters.peek()
    for letter in peeked:
        print(f"  {letter.kind:<14} {letter.sync_run_id or '-'}")
    if peeked:
        kinds = Counter(letter.kind for letter in peeked)
        print("Peeked " + ", ".join(f"{n} {kind}" for kind, n in sorted(kinds.items())))
    return 0


if __name__ == "__main__":
    sys.exit(main())
