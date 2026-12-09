"""Invoke a Lambda on Floci, print its result and log tail, fail if it failed.

Used by `make migrate-lambda`: python scripts/invoke_lambda.py FUNCTION [JSON_PAYLOAD]
"""

import base64
import json
import sys

import boto3


def main() -> int:
    if len(sys.argv) not in (2, 3):
        print("Usage: python scripts/invoke_lambda.py FUNCTION [JSON_PAYLOAD]", file=sys.stderr)
        return 2
    function, payload = sys.argv[1], sys.argv[2] if len(sys.argv) == 3 else "{}"
    response = boto3.client("lambda").invoke(
        FunctionName=function, Payload=payload.encode(), LogType="Tail"
    )
    log = base64.b64decode(response.get("LogResult", "")).decode(errors="replace")
    result = json.loads(response["Payload"].read() or b"null")
    if log:
        print(log.rstrip())
    if response.get("FunctionError"):
        print(f"FAIL  {function}: {json.dumps(result)}", file=sys.stderr)
        return 1
    print(f"OK    {function}: {json.dumps(result)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
