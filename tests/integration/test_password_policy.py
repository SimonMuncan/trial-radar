"""The API's password rules must match the user pool's (infra/cognito.tf)."""

import boto3
import pytest

from trialradar.auth.passwords import POOL_PASSWORD_POLICY, PasswordPolicy
from trialradar.config import get_settings

pytestmark = pytest.mark.integration


def test_api_password_policy_matches_the_user_pool() -> None:
    pool = boto3.client("cognito-idp").describe_user_pool(
        UserPoolId=get_settings().cognito_user_pool_id
    )["UserPool"]
    policy = pool["Policies"]["PasswordPolicy"]
    pool_policy = PasswordPolicy(
        minimum_length=policy["MinimumLength"],
        require_uppercase=policy["RequireUppercase"],
        require_lowercase=policy["RequireLowercase"],
        require_numbers=policy["RequireNumbers"],
        require_symbols=policy.get("RequireSymbols", False),
    )

    assert pool_policy == POOL_PASSWORD_POLICY, (
        "Update POOL_PASSWORD_POLICY in auth/passwords.py to match infra/cognito.tf"
    )
