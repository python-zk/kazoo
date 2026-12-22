"""Thin pytest glue for the kazoo ZooKeeper integration harness.

This module holds the pytest-facing fixture and hook *definitions* so that
pytest can discover them through the integration ``conftest``. All harness
logic — axis resolution, ensemble and client plumbing, Docker availability and
bind-mount translation, capture / keylog / Kerberos assembly, and marker
evaluation — lives in :mod:`kazoo.testing.common`, which stays importable
without pytest or a Docker engine.
"""

from __future__ import annotations

import functools
import os
import pathlib
import uuid
from importlib import resources
from typing import TYPE_CHECKING

import pytest

from kazoo.testing import common

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import Any

    from testcontainers.compose import DockerCompose

    from kazoo.client import KazooClient

__all__ = [
    "docker_compose",
    "docker_compose_config",
    "docker_env",
    "zkchroot",
    "zkclient",
    "zkensemble",
    "zkensemble_session",
    "zksuperadmin_client",
]


def pytest_addoption(parser: pytest.Parser) -> None:
    """Register CLI options for the three testing axes."""
    parser.addoption(
        "--zk-version",
        action="store",
        default=None,
        help=(
            "ZooKeeper server version (e.g. 3.7, 3.8, 3.9). "
            "Defaults to $KAZOO_TESTING_ZK_VERSION or $ZK_VERSION or '3.9.5'."
        ),
    )
    parser.addoption(
        "--zk-auth",
        action="store",
        default=None,
        choices=[mode.value for mode in common.ZKAuthMode],
        help=(
            "ZooKeeper authentication flavor: plain, digest, sasl_digest, "
            "sasl_gssapi, tls. Defaults to $KAZOO_TESTING_ZK_AUTH or "
            "$ZK_AUTH or 'plain'."
        ),
    )
    parser.addoption(
        "--zk-features",
        action="store",
        default=None,
        help=(
            "Comma-separated ZooKeeper feature set: standard, ttl, readonly, "
            "reconfig, capture. Defaults to $KAZOO_TESTING_ZK_FEATURES or "
            "$ZK_FEATURES or 'standard'."
        ),
    )


def pytest_configure(config: pytest.Config) -> None:
    """Register our custom markers so pytest knows about them."""
    config.addinivalue_line(
        "markers",
        "zk_version(spec): Run only when the active ZK version matches "
        "the PEP 440 SpecifierSet.",
    )
    config.addinivalue_line(
        "markers",
        "zk_auth(modes): Run only when the active ZK auth mode is one "
        "of the specified modes.",
    )
    config.addinivalue_line(
        "markers",
        "zk_features(features): Run only when all specified features "
        "are active on the ensemble.",
    )


def pytest_collection_modifyitems(
    session: pytest.Session,
    config: pytest.Config,
    items: list[pytest.Item],
) -> None:
    """Apply collection-time skip evaluation for the axis markers.

    Incompatible tests are skipped before any client/ensemble is spun up, so
    they never attempt connections. Axis options are read without mutating
    ``os.environ`` so ``docker_env`` snapshots a clean environment.
    """
    version, auth, features = common._resolve_axis_options(
        config, export_env=False
    )
    for item in items:
        reason = common._evaluate_axis_markers(item, version, auth, features)
        if reason is not None:
            item.add_marker(pytest.mark.skip(reason=reason))


@pytest.fixture(scope="session", autouse=True)
def docker_env(
    pytestconfig: pytest.Config,
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[common.KazooZkEnv]:
    tmp_path: pathlib.Path = tmp_path_factory.getbasetemp()
    old_environ = dict(os.environ)
    try:
        # Compose interpolates ${KAZOO_TESTING_ZK_WORK_DIR} into bind-mount
        # sources. Host-side file ops below keep the native Path; the env var
        # is what compose hands to the daemon, so it may need translation to
        # a daemon-visible mount path on Windows-remotes (see
        # _daemon_mount_path).
        os.environ["KAZOO_TESTING_ZK_WORK_DIR"] = common._daemon_mount_path(
            tmp_path
        )
        # Unique per-session compose project name keeps parallel test runs (and
        # any stray stacks from other projects) isolated from each other.
        os.environ["COMPOSE_PROJECT_NAME"] = f"kazoo-{uuid.uuid4().hex[:8]}"
        version, auth, features = common._resolve_axis_options(pytestconfig)
        yield common.KazooZkEnv(
            version=version,
            workdir=tmp_path,
            auth=auth,
            features=features,
        )
    finally:
        os.environ.clear()
        os.environ.update(old_environ)


@pytest.fixture(scope="session")
def docker_compose_config(
    docker_env: common.KazooZkEnv,
) -> dict[str, Any]:
    """Resolve the docker-compose overlay files for the active axis.

    The base file (``docker-compose.base.yml``) is always included. For any
    non-plain authentication flavor an overlay file
    (``docker-compose.auth-<auth>.yml``) is layered on top via docker-compose
    multi-file support. The capture feature layers
    ``docker-compose.features-capture.yml`` over whatever base/auth is active.

    Interpolation variables (KAZOO_TESTING_ZK_VERSION,
    KAZOO_TESTING_ZK_FEATURES_JVMFLAGS, KAZOO_TESTING_ZK_WORK_DIR,
    COMPOSE_PROJECT_NAME) are exported to the process environment by
    :func:`~kazoo.testing.common._resolve_axis_options` (via ``docker_env``)
    and this fixture before ``docker_compose`` runs.
    """
    auth = docker_env.auth
    features = docker_env.features
    compose_files = common.resolve_compose_files(auth, features)
    jvm_flags = []
    for feature in features:
        for prop in common.FEATURE_JVM_PROPERTIES.get(feature, ()):
            jvm_flags.append(prop)
    os.environ["KAZOO_TESTING_ZK_FEATURES_JVMFLAGS"] = " ".join(jvm_flags)
    return {
        "version": docker_env.version,
        "auth": auth,
        "features": features,
        "compose_files": compose_files,
    }


@pytest.fixture(scope="session")
def docker_compose(
    request: pytest.FixtureRequest,
    docker_compose_config: dict[str, Any],
    docker_env: common.KazooZkEnv,
) -> Iterator[DockerCompose]:
    """Start the ZooKeeper ensemble stack via docker-compose (testcontainers).

    Session-scoped: the ensemble is brought up once before the first test and
    torn down (including volumes) after the last test. Individual ensemble
    members are controlled per-test through :meth:`ZkEnsemble.stop` /
    :meth:`ZkEnsemble.start`.

    The ``testcontainers.compose.DockerCompose`` driver is imported lazily so
    that ``kazoo.testing`` stays importable in environments where the
    test-only dependency is not installed.
    """
    from testcontainers.compose import DockerCompose

    # Compose files and the resources they reference (jaas/, dockerfiles/)
    # live in the kazoo.testing package. Locate the directory via
    # importlib.resources so discovery does not depend on __file__ (it
    # resolves to the real on-disk dir for any filesystem-backed install).
    with resources.as_file(resources.files("kazoo.testing")) as context_path:
        context = str(context_path)
        # Relative bind-mount sources in the compose overlays (./jaas/...) are
        # interpolated through ${KAZOO_TESTING_ZK_COMPOSE_DIR} so they can be
        # translated to a daemon-visible mount path on Windows-remote setups,
        # exactly like ${KAZOO_TESTING_ZK_WORK_DIR} above.
        os.environ["KAZOO_TESTING_ZK_COMPOSE_DIR"] = common._daemon_mount_path(
            context_path
        )
        common._ensure_docker_available(context)

        compose = DockerCompose(
            context=context,
            compose_file_name=docker_compose_config["compose_files"],
        )

        # Capture preflight: when `capture` is active, build the in-repo image
        # declared by the capture overlay (dockerfiles/capture) *before* `up`,
        # so a build failure aborts the session with an actionable message
        # instead of failing opaquely mid-`up` (a network/registry outage for
        # `apk` tshark is reported here).
        if common.ZKFeature.CAPTURE in docker_compose_config["features"]:
            # Pre-create the host captures bind-mount directory before
            # `compose.start()`. On native Linux, letting the Docker daemon
            # auto-create a missing bind-mount source produces a root:root 0755
            # directory that prevents the unprivileged host test process from
            # creating `captures/tls/` during `_assemble_tls_keylog()`.
            # Alpine's `/usr/bin/dumpcap` also carries file capabilities
            # (`cap_net_admin,cap_net_raw=eip`), which strips CAP_DAC_OVERRIDE
            # even for container UID 0, so the directory must be world-writable
            # (still confined under pytest's 0700 `tmp_path` parent).
            captures_dir = docker_env.workdir / "captures"
            captures_dir.mkdir(parents=True, exist_ok=True)
            captures_dir.chmod(0o777)
            common._build_capture_images(compose, context)

        started = False
        try:
            compose.start()
            # Belt-and-suspenders beyond `up --wait`: fail fast with a precise
            # message if any ensemble member's ZK JVM is not actually healthy.
            # The healthcheck lives on the -service services (the netns holders
            # zoo1/zoo2/zoo3 run no JVM and carry no healthcheck).
            for node in ("zoo1-service", "zoo2-service", "zoo3-service"):
                container = compose.get_container(node)
                if container.Health != "healthy":
                    raise RuntimeError(
                        f"{node} did not become healthy after `docker compose "
                        f"up --wait` (state={container.State!r}, "
                        f"health={container.Health!r})"
                    )
            started = True
            yield compose
        finally:
            try:
                # Runs even when `start()` itself raised partway (e.g. one node
                # never became healthy), so container logs are dumped and
                # `down --volumes` cleans up the stack.
                if not started or request.session.testsfailed:
                    common.dump_ensemble_logs(compose)
                # Assemble the TLS keylog + context certs before the stack
                # goes down, so the decryption material for the pcapng
                # artifacts is available after teardown. No-op on
                # non-tls/non-capture runs.
                emitted = common._assemble_tls_keylog(
                    docker_env.workdir, docker_env.auth, docker_env.features
                )
                if emitted:
                    paths = ", ".join(map(str, emitted))
                    print(f"[kazoo] capture keylog artifacts: {paths}")  # noqa: T201
            finally:
                # Teardown never deletes capture artifacts: `down --volumes`
                # removes only *named compose volumes* (the tmpfs zooN data
                # volumes), never the bound directories under
                # ${KAZOO_TESTING_ZK_WORK_DIR} (captures/, logs/, certs/,
                # agent/), so the pcapngs + decryption material survive
                # unchanged and remain on disk after the session for analysis.
                compose.stop()


@pytest.fixture(scope="session")
def zkensemble_session(
    docker_compose: DockerCompose,
    docker_env: common.KazooZkEnv,
) -> common._EnsembleEndpoints:
    """Resolve immutable ensemble host/ports and Kerberos env once per session.

    The network-holder containers (``zoo1``..``zoo3``) retain their published
    ephemeral host ports across member process restarts, and host-side
    ``kinit`` reads ``krb5.client.conf`` plus host Kerberos defaults (capped
    by the realm ``max_life``, which far exceeds any test session), so port
    discovery and ``kinit`` run once per session.
    """
    endpoints = common._resolve_ensemble_endpoints(
        docker_compose, docker_env.auth
    )
    if docker_env.auth is common.ZKAuthMode.SASL_GSSAPI:
        common._export_krb5_client_env(docker_env, docker_compose)
    return endpoints


@pytest.fixture(scope="function")
def zkensemble(
    docker_compose: DockerCompose,
    docker_env: common.KazooZkEnv,
    zkensemble_session: common._EnsembleEndpoints,
) -> Iterator[common.ZkEnsemble]:
    """Provide a lightweight per-test handle on the running ZooKeeper ensemble.

    Reuses the session-resolved host/ports and Kerberos environment from
    :func:`zkensemble_session` so each test can create its own clients and
    stop/start individual ensemble members, restarting any still-stopped
    members on teardown.
    """
    ensemble = common.ZkEnsemble(
        zk_ip=zkensemble_session.zk_ip,
        zk1_port=zkensemble_session.zk1_port,
        zk2_port=zkensemble_session.zk2_port,
        zk3_port=zkensemble_session.zk3_port,
        version=docker_env.version,
        workdir=docker_env.workdir,
        auth=docker_env.auth,
        features=docker_env.features,
        compose=docker_compose,
    )
    try:
        yield ensemble
    finally:
        ensemble.restart_stopped()


@pytest.fixture(scope="function")
def zkchroot(request: pytest.FixtureRequest) -> str:
    """Unique per-test chroot path within the active ensemble."""
    nodeid = request.node.nodeid
    file_part, sep, item_part = nodeid.partition("::")
    if sep:
        base = f"{os.path.basename(file_part)}::{item_part}".replace("/", "_")
    else:
        base = os.path.basename(nodeid)
    return f"/{base}-{uuid.uuid4().hex[:8]}"


@pytest.fixture(scope="function")
def zkclient(
    zkensemble: common.ZkEnsemble,
    zkchroot: str,
) -> Iterator[KazooClient]:
    """Create a KazooClient instance connected to the ensemble."""
    client = zkensemble.get_client()
    setattr(
        client,
        "harness_expire_session",
        functools.partial(
            zkensemble.expire_session,
            client=client,
            event_factory=client.handler.event_object,
        ),
    )
    try:
        client.start()
        client.ensure_path(zkchroot)
        client.chroot = zkchroot
        yield client
    finally:
        common._close_client(client)


@pytest.fixture(scope="function")
def zksuperadmin_client(
    zkensemble: common.ZkEnsemble,
    zkchroot: str,
) -> Iterator[KazooClient]:
    """Create a KazooClient connected as superadmin to the ensemble."""
    client = zkensemble.get_client(superadmin=True)
    try:
        client.start()
        client.ensure_path(zkchroot)
        client.chroot = zkchroot
        yield client
    finally:
        common._close_client(client)
