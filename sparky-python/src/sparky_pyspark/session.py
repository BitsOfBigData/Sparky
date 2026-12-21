"""Drop-in SparkySession builder for PySpark (classic mode)."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, Union

from pyspark import SparkConf
from pyspark.core.context import SparkContext
from pyspark.sql import SparkSession

from ._jars import (
    delta_maven_coordinate,
    iceberg_maven_coordinate,
    kafka_maven_coordinate,
)
from ._jvm import _merge_csv, ensure_sparky_gateway
from ._local_relation import LOCAL_RELATION_ENABLED_CONF, install_local_relation_hook

PROFILE_ENV_VAR = "SPARKY_PROFILE"
PYTEST_CLI_PROFILE_ENV_VAR = "_SPARKY_PYTEST_CLI_PROFILE"

_log = logging.getLogger("sparky_pyspark")

_PROFILE_ALIASES = {
    "stock": "stock",
    "singlenodeconfig": "singleNodeConfig",
    "single_node_config": "singleNodeConfig",
    "planrewrites": "planRewrites",
    "plan_rewrites": "planRewrites",
    "patchedengine": "patchedEngine",
    "patched_engine": "patchedEngine",
}

_COMPONENT_ALIASES = {
    "delta": "DELTA_LAKE",
    "delta_lake": "DELTA_LAKE",
    "deltalake": "DELTA_LAKE",
    "delta-lake": "DELTA_LAKE",
    "iceberg": "ICEBERG",
    "kafka": "KAFKA",
    "none": "NONE",
    "auto_detect": "AUTO_DETECT",
}


def normalize_profile(name: str) -> str:
    key = name.strip().lower()
    if key not in _PROFILE_ALIASES:
        known = "stock, singleNodeConfig, planRewrites, patchedEngine"
        raise ValueError(f"sparky: unknown profile '{name}' (known: {known})")
    return _PROFILE_ALIASES[key]


def normalize_component(name: str) -> str:
    key = name.strip().lower()
    if key not in _COMPONENT_ALIASES:
        known = ", ".join(sorted(set(_COMPONENT_ALIASES.values())))
        raise ValueError(f"sparky: unknown component '{name}' (known: {known})")
    return _COMPONENT_ALIASES[key]


@dataclass(frozen=True)
class EnvConfiguredProfile:
    """Profile selector that reads `SPARKY_PROFILE` / `--sparky-profile` and falls back to `default`."""

    default: str = "planRewrites"
    components: Tuple[str, ...] = ()
    without: Tuple[str, ...] = ()


def env_configured(
    default: str = "planRewrites",
    components: Sequence[str] = (),
    *,
    without: Sequence[str] = (),
) -> EnvConfiguredProfile:
    """Select the profile from `SPARKY_PROFILE` / `--sparky-profile`, falling back to `default`."""
    return EnvConfiguredProfile(
        default=normalize_profile(default),
        components=tuple(normalize_component(c) for c in components),
        without=tuple(without),
    )


class _ClassProperty:
    def __init__(self, func):
        self._func = func

    def __get__(self, obj, owner):
        return self._func(owner)


class SparkySession:
    """Entry point for creating a PySpark SparkSession backed by a Sparky profile.

    Profile selection follows one rule:
    - Omit `.profile(...)` (or pass `sparky.env_configured(default=...)`) so `SPARKY_PROFILE` /
      `--sparky-profile` decides, falling back to `planRewrites` (or `default`).
    - Pass a fixed profile name (`.profile("patchedEngine")`) to always use that profile.
    """

    class Builder:
        def __init__(self) -> None:
            self._options: Dict[str, str] = {}
            self._fixed_profile: Optional[str] = None
            self._env_default_profile: str = "planRewrites"
            self._env_configured: bool = True
            self._components: List[str] = []
            self._without_groups: List[str] = []
            self._app_name: str = "sparky"

        def profile(
            self,
            name_or_env: Union[str, EnvConfiguredProfile],
            components: Sequence[str] = (),
            *,
            without: Sequence[str] = (),
        ) -> "SparkySession.Builder":
            """Select a fixed Sparky profile (`stock`, `singleNodeConfig`, `planRewrites`, `patchedEngine`)
            or an environment-configured selector (`sparky.env_configured(default=...)`)."""
            if isinstance(name_or_env, EnvConfiguredProfile):
                self._env_configured = True
                self._fixed_profile = None
                self._env_default_profile = name_or_env.default
                for c in name_or_env.components:
                    if c not in self._components:
                        self._components.append(c)
                self._without_groups = list(name_or_env.without)
            else:
                self._env_configured = False
                self._fixed_profile = normalize_profile(name_or_env)
                self._without_groups = []
            for c in components:
                norm = normalize_component(c)
                if norm not in self._components:
                    self._components.append(norm)
            if without:
                self._without_groups.extend(without)
            return self

        def components(self, *names: str) -> "SparkySession.Builder":
            for c in names:
                norm = normalize_component(c)
                if norm not in self._components:
                    self._components.append(norm)
            return self

        def without(self, *group_names: str) -> "SparkySession.Builder":
            self._without_groups.extend(group_names)
            return self

        def appName(self, name: str) -> "SparkySession.Builder":
            self._app_name = name
            self._options["spark.app.name"] = name
            return self

        def master(self, master: str) -> "SparkySession.Builder":
            self._options["spark.master"] = master
            return self

        def config(
            self,
            key: Optional[str] = None,
            value: Optional[Any] = None,
            conf: Optional[SparkConf] = None,
            *,
            map: Optional[Dict[str, Any]] = None,
        ) -> "SparkySession.Builder":
            if conf is not None:
                for k, v in conf.getAll():
                    self._set_option(k, v)
            elif map is not None:
                for k, v in map.items():
                    self._set_option(k, v)
            elif key is not None and value is not None:
                self._set_option(key, value)
            else:
                raise ValueError("sparky: config() requires (key, value), conf=..., or map=...")
            return self

        def _set_option(self, key: str, value: Any) -> None:
            str_val = "true" if value is True else ("false" if value is False else str(value))
            if key in ("spark.jars", "spark.jars.packages", "spark.jars.repositories", "spark.sql.extensions"):
                self._options[key] = _merge_csv(self._options.get(key), [str_val])
            else:
                self._options[key] = str_val

        def with_delta_pip(
            self,
            *,
            extra_packages: Optional[Iterable[str]] = None,
            enable_component: bool = True,
        ) -> "SparkySession.Builder":
            """Attach Delta Lake Maven coordinates matching the installed `delta-spark` package."""
            pkgs = [delta_maven_coordinate()]
            if extra_packages:
                pkgs.extend(extra_packages)
            self._options["spark.jars.packages"] = _merge_csv(
                self._options.get("spark.jars.packages"), pkgs
            )
            self._set_option("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            self._options.setdefault(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            if enable_component and "DELTA_LAKE" not in self._components:
                self._components.append("DELTA_LAKE")
            return self

        def with_iceberg(
            self,
            *,
            catalog: Optional[str] = "local",
            warehouse: Optional[str] = None,
            version: Optional[str] = None,
            enable_component: bool = True,
        ) -> "SparkySession.Builder":
            """Attach Iceberg Spark runtime Maven coordinates and optional Hadoop catalog config."""
            coord, repo = iceberg_maven_coordinate(version)
            self._options["spark.jars.packages"] = _merge_csv(
                self._options.get("spark.jars.packages"), [coord]
            )
            if repo:
                self._options["spark.jars.repositories"] = _merge_csv(
                    self._options.get("spark.jars.repositories"), [repo]
                )
            self._set_option(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            if catalog:
                self._options.setdefault(
                    f"spark.sql.catalog.{catalog}",
                    "org.apache.iceberg.spark.SparkCatalog",
                )
                self._options.setdefault(f"spark.sql.catalog.{catalog}.type", "hadoop")
                if warehouse:
                    self._options[f"spark.sql.catalog.{catalog}.warehouse"] = warehouse
            if enable_component and "ICEBERG" not in self._components:
                self._components.append("ICEBERG")
            return self

        def with_kafka(self, *, docker: bool = True) -> "SparkySession.Builder":
            """Attach `spark-sql-kafka-0-10` so Spark `format('kafka')` works with `sparky_kafka`."""
            self._options["spark.jars.packages"] = _merge_csv(
                self._options.get("spark.jars.packages"), [kafka_maven_coordinate()] + (["org.testcontainers:testcontainers-kafka:2.0.5"] if docker else [])
            )
            return self

        def _resolved_profile_name(self) -> Tuple[str, str]:
            cli_val = os.environ.get(PYTEST_CLI_PROFILE_ENV_VAR, "").strip()
            env_val = os.environ.get(PROFILE_ENV_VAR, "").strip()

            if not self._env_configured:
                assert self._fixed_profile is not None
                if cli_val and normalize_profile(cli_val) != self._fixed_profile:
                    raise ValueError(
                        f"sparky: --sparky-profile={cli_val} cannot override a fixed profile "
                        f"'{self._fixed_profile}' in code; use "
                        f".profile(sparky.env_configured(default='{self._fixed_profile}')) or omit .profile()."
                    )
                if env_val:
                    env_norm = normalize_profile(env_val)
                    if env_norm != self._fixed_profile:
                        _log.warning(
                            "sparky: %s requests profile '%s', but code fixed profile '%s'; keeping '%s' "
                            "(use sparky.env_configured(...) or omit .profile() to let the environment choose)",
                            PROFILE_ENV_VAR,
                            env_norm,
                            self._fixed_profile,
                            self._fixed_profile,
                        )
                return self._fixed_profile, "code"

            if env_val:
                src = "--sparky-profile" if cli_val else PROFILE_ENV_VAR
                return normalize_profile(env_val), src
            return self._env_default_profile, "default"

        def getOrCreate(self) -> SparkSession:
            profile_name, source = self._resolved_profile_name()
            existing = SparkSession._instantiatedSession
            if existing is not None and existing._sc._jsc is not None:
                return _reuse_or_verify_existing(existing, profile_name, self._components)

            return self._create_sparky_session(profile_name, source)

        def _create_sparky_session(self, profile_name: str, source: str) -> SparkSession:
            opts = dict(self._options)
            if profile_name != "stock":
                opts.setdefault("spark.ui.enabled", "false")
                if os.name == "posix":
                    # Avoids Linux/macOS loopback TCP Delayed ACK (~40 ms stall per reused Python UDF call).
                    opts.setdefault("spark.python.unix.domain.socket.enabled", "true")
                if profile_name in ("planRewrites", "patchedEngine"):
                    opts.setdefault(LOCAL_RELATION_ENABLED_CONF, "true")

            gw = ensure_sparky_gateway(opts, include_sparky_jars=True)
            jvm = gw.jvm

            profiles_mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.SparkyProfiles$"), "MODULE$")
            components_csv = ",".join(self._components) if self._components else "AUTO_DETECT"
            j_profile = profiles_mod.forResolved(profile_name, components_csv, self._env_configured, source)

            if self._without_groups:
                str_array = gw.new_array(jvm.java.lang.String, len(self._without_groups))
                for idx, g in enumerate(self._without_groups):
                    str_array[idx] = g
                j_profile = j_profile.without(str_array)

            session_mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.SparkySession$"), "MODULE$")
            j_builder = session_mod.builder().profile(j_profile).appName(self._app_name)

            j_map = jvm.java.util.HashMap()
            for k, v in opts.items():
                j_map.put(str(k), str(v))
            j_builder = j_builder.config(j_map)

            j_session = j_builder.getOrCreate()
            j_sc = j_session.sparkContext()
            java_sc = jvm.org.apache.spark.api.java.JavaSparkContext(j_sc)
            py_conf = SparkConf(_jvm=jvm, _jconf=j_sc.getConf())
            sc = SparkContext(gateway=gw, jsc=java_sc, conf=py_conf)
            session = SparkSession(sc, jsparkSession=j_session)
            if profile_name != "stock":
                install_local_relation_hook(session)
            return session

    @_ClassProperty
    def builder(cls) -> "SparkySession.Builder":
        return cls.Builder()

    @classmethod
    def from_builder(cls, spark_builder: SparkSession.Builder) -> "SparkySession.Builder":
        """Adopt all options from an existing `SparkSession.Builder` (e.g. `configure_spark_with_delta_pip(...)`)."""
        b = cls.Builder()
        raw_opts = getattr(spark_builder, "_options", {})
        for k, v in raw_opts.items():
            b.config(k, v)
        if "spark.app.name" in raw_opts:
            b._app_name = str(raw_opts["spark.app.name"])
        return b

    @staticmethod
    def profile_of(spark: SparkSession) -> Optional[str]:
        """Return the active Sparky profile name on `spark`, or None if plain Spark."""
        try:
            val = spark.conf.get("spark.sparky.profile", None)
            return val if val else None
        except Exception:
            return None


def _reuse_or_verify_existing(
    existing: SparkSession,
    profile_name: str,
    components: Sequence[str],
) -> SparkSession:
    jvm = existing._jvm
    profiles_mod = getattr(getattr(jvm, "com.bitsofbigdata.sparky.SparkyProfiles$"), "MODULE$")
    requested = profiles_mod.fromName(profile_name, ",".join(components))
    if not requested.isActiveIn(existing._jsparkSession):
        running = SparkySession.profile_of(existing) or "no Sparky profile"
        raise RuntimeError(
            f"sparky: this JVM already has a SparkSession with '{running}', requested '{profile_name}'."
        )
    return existing
