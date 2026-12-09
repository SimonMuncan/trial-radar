"""Add a user to the Cognito admin group: `make admin EMAIL=you@example.com`.

The group is a claim in the access token, so the user must log in again for it
to take effect. Local tool; on AWS use the console or the AWS CLI.
"""

import sys

import boto3

from trialradar.config import get_settings


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: python scripts/add_admin.py EMAIL", file=sys.stderr)
        return 2
    email = sys.argv[1].strip().lower()  # same normalization as the API
    settings = get_settings()
    cognito = boto3.client("cognito-idp")
    try:
        cognito.admin_add_user_to_group(
            UserPoolId=settings.cognito_user_pool_id,
            Username=email,
            GroupName=settings.admin_group,
        )
    except cognito.exceptions.UserNotFoundException:
        print(f"FAIL  no user {email} (sign up first: POST /auth/signup)", file=sys.stderr)
        return 1
    print(f"OK    {email} is in '{settings.admin_group}'. Log in again to get a new token.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
