"""The user pool's password policy, checked before calling Cognito so sign-up can
say exactly which requirement is missing. Cognito still enforces it as well.

POOL_PASSWORD_POLICY mirrors `password_policy` in infra/cognito.tf. An integration
test compares the two (tests/integration/test_password_policy.py).
"""

import string
from collections.abc import Callable
from dataclasses import dataclass

# Cognito's character classes: ASCII only, as documented for user pools.
UPPERCASE = frozenset(string.ascii_uppercase)
LOWERCASE = frozenset(string.ascii_lowercase)
DIGITS = frozenset(string.digits)
SYMBOLS = frozenset("^$*.[]{}()?\"!@#%&/\\,><':;|_~`=+- ")


@dataclass(frozen=True, slots=True)
class PasswordPolicy:
    minimum_length: int
    require_uppercase: bool
    require_lowercase: bool
    require_numbers: bool
    require_symbols: bool

    def _rules(self) -> list[tuple[str, Callable[[str], bool]]]:
        rules: list[tuple[str, Callable[[str], bool]]] = [
            (
                f"at least {self.minimum_length} characters",
                lambda p: len(p) >= self.minimum_length,
            ),
        ]
        if self.require_uppercase:
            rules.append(("an uppercase letter (A-Z)", lambda p: bool(set(p) & UPPERCASE)))
        if self.require_lowercase:
            rules.append(("a lowercase letter (a-z)", lambda p: bool(set(p) & LOWERCASE)))
        if self.require_numbers:
            rules.append(("a number (0-9)", lambda p: bool(set(p) & DIGITS)))
        if self.require_symbols:
            rules.append(("a symbol such as ! @ # $ %", lambda p: bool(set(p) & SYMBOLS)))
        rules.append(("no space at the start or end", lambda p: p == p.strip()))
        return rules

    def requirements(self) -> list[str]:
        return [label for label, _ in self._rules()]

    def unmet(self, password: str) -> list[str]:
        """The requirements this password misses, in the order of requirements()."""
        return [label for label, met in self._rules() if not met(password)]


POOL_PASSWORD_POLICY = PasswordPolicy(
    minimum_length=12,
    require_uppercase=True,
    require_lowercase=True,
    require_numbers=True,
    require_symbols=False,
)
