"""Unit tests for A2 (stock profile) and A3 (env_configured & fixed-profile CLI error)."""

from __future__ import annotations

import pytest

import sparky_pyspark as sparky
from sparky_pyspark import InMemoryKafka, SparkySession
from sparky_pyspark.session import PROFILE_ENV_VAR, PYTEST_CLI_PROFILE_ENV_VAR


def test_resolve_profile_rule(monkeypatch):
    monkeypatch.delenv(PROFILE_ENV_VAR, raising=False)
    monkeypatch.delenv(PYTEST_CLI_PROFILE_ENV_VAR, raising=False)

    # 1. No profile in code -> default planRewrites, env/CLI overrides
    assert SparkySession.builder._resolved_profile_name() == ("planRewrites", "default")

    monkeypatch.setenv(PROFILE_ENV_VAR, "singleNodeConfig")
    assert SparkySession.builder._resolved_profile_name() == ("singleNodeConfig", "SPARKY_PROFILE")

    monkeypatch.setenv(PYTEST_CLI_PROFILE_ENV_VAR, "patchedEngine")
    monkeypatch.setenv(PROFILE_ENV_VAR, "patchedEngine")
    assert SparkySession.builder._resolved_profile_name() == ("patchedEngine", "--sparky-profile")

    # 2. env_configured(default=...) -> honors CLI/env, falls back to default
    env_p = sparky.env_configured(default="patchedEngine")
    monkeypatch.setenv(PYTEST_CLI_PROFILE_ENV_VAR, "stock")
    monkeypatch.setenv(PROFILE_ENV_VAR, "stock")
    assert SparkySession.builder.profile(env_p)._resolved_profile_name() == ("stock", "--sparky-profile")

    monkeypatch.delenv(PYTEST_CLI_PROFILE_ENV_VAR, raising=False)
    monkeypatch.delenv(PROFILE_ENV_VAR, raising=False)
    assert SparkySession.builder.profile(env_p)._resolved_profile_name() == ("patchedEngine", "default")

    # 3. Fixed profile in code -> stays fixed; conflicting --sparky-profile fails with clear error
    assert SparkySession.builder.profile("patchedEngine")._resolved_profile_name() == ("patchedEngine", "code")

    monkeypatch.setenv(PYTEST_CLI_PROFILE_ENV_VAR, "patchedEngine")
    assert SparkySession.builder.profile("patchedEngine")._resolved_profile_name() == ("patchedEngine", "code")

    monkeypatch.setenv(PYTEST_CLI_PROFILE_ENV_VAR, "stock")
    with pytest.raises(ValueError, match="env_configured"):
        SparkySession.builder.profile("patchedEngine")._resolved_profile_name()

    # 4. Unknown profile lists all four
    monkeypatch.delenv(PYTEST_CLI_PROFILE_ENV_VAR, raising=False)
    with pytest.raises(ValueError, match="stock") as exc:
        SparkySession.builder.profile("bogus")
    for name in ("stock", "singleNodeConfig", "planRewrites", "patchedEngine"):
        assert name in str(exc.value)


def test_stock_profile_uses_local_star_and_in_memory_kafka():
    s = (
        SparkySession.builder
        .appName("sparky-py-stock-test")
        .profile("stock")
        .with_kafka()
        .getOrCreate()
    )
    try:
        assert SparkySession.profile_of(s) == "stock"
        assert s.sparkContext.master == "local[*]"
        with InMemoryKafka.new_broker(s) as kafka:
            kafka.create_topic("ping")
            kafka.send("ping", "hello", key="k1")
            df = (
                s.read.format("kafka")
                .option("kafka.bootstrap.servers", kafka.bootstrap_servers)
                .option("subscribe", "ping")
                .load()
            )
            assert df.count() == 1
    finally:
        s.stop()
