"""Optional pytest plugin for Sparky.

Deliberately does NOT register a fixture named `spark` (so it never collides with or gets
silently shadowed by a repository's own `conftest.py` `spark` fixture).
"""

from __future__ import annotations

import os
from typing import Iterator, Optional

import pytest

from .kafka import DockerKafka, KafkaBroker
from .session import PROFILE_ENV_VAR, PYTEST_CLI_PROFILE_ENV_VAR, normalize_profile


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("sparky", "Sparky fast PySpark testing")
    group.addoption(
        "--sparky-profile",
        action="store",
        default=None,
        help="Select Sparky profile: stock | singleNodeConfig | planRewrites | patchedEngine",
    )


def pytest_configure(config: pytest.Config) -> None:
    cli_profile: Optional[str] = config.getoption("--sparky-profile", default=None)
    if cli_profile:
        normalized = normalize_profile(cli_profile)
        os.environ[PROFILE_ENV_VAR] = normalized
        os.environ[PYTEST_CLI_PROFILE_ENV_VAR] = normalized
    else:
        os.environ.pop(PYTEST_CLI_PROFILE_ENV_VAR, None)


@pytest.fixture(scope="session")
def sparky_profile(request: pytest.FixtureRequest) -> str:
    cli = request.config.getoption("--sparky-profile", default=None)
    if cli:
        return normalize_profile(cli)
    env = os.environ.get(PROFILE_ENV_VAR, "").strip()
    return normalize_profile(env) if env else "planRewrites"


@pytest.fixture(scope="session")
def _sparky_broker(spark) -> Iterator[KafkaBroker]:
    with DockerKafka.start(spark) as broker:
        yield broker


@pytest.fixture
def sparky_kafka(_sparky_broker: KafkaBroker) -> KafkaBroker:
    """One native Docker broker per pytest worker. Use distinct physical topic names."""
    return _sparky_broker
