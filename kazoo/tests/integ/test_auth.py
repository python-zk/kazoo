"""Authentication integration tests for the auth axis.

Covers digest and mutual-TLS authentication (positive and negative cases) and
provides shared rejection/dependency helpers reused by :mod:`test_sasl` for
the ``sasl_digest`` and ``sasl_gssapi`` flavors.

Tests are gated with the ``zk_auth`` marker so they only run under the flavor
they exercise; incompatible runs are skipped at collection time.

Notes on negative auth/SASL assertions:

* ZooKeeper enforces SASL authentication via ``enforce.auth.enabled=true`` +
  ``enforce.auth.schemes=sasl`` (the legacy ``requireClientAuthScheme`` key is
  not recognized by ZK 3.7+). When the server rejects a client it returns the
  -124 error which kazoo maps to :class:`SessionClosedRequireSaslError`.
* ``client.start()`` may return before the failure is processed (the session
  can be marked CONNECTED before the SASL exchange completes), so
  :func:`assert_auth_rejected` handles both synchronous ``start()`` failures
  and asynchronous session teardown.
"""

from __future__ import annotations

import time

import pytest

from kazoo.exceptions import (
    AuthFailedError,
    ConnectionClosedError,
    ConnectionLoss,
    NoAuthError,
    SessionClosedRequireSaslError,
)
from kazoo.protocol.states import KazooState
from kazoo.security import make_digest_acl
from kazoo.testing import common as testing_common


def _require_puresasl():
    """Skip unless the pure-sasl library (client-side SASL) is installed."""
    try:
        import puresasl  # noqa: F401
    except ImportError:
        pytest.skip("pure-sasl not installed; SASL mechanisms unavailable")


def _require_kerberos():
    """Skip unless the pykerberos module (GSSAPI mechanism) is installed."""
    try:
        import kerberos  # noqa: F401
    except ImportError:
        pytest.skip("pykerberos not installed; GSSAPI unavailable")


def _wait_until_unusable(client, timeout=10.0):
    """Wait until a client's session is no longer usable.

    Returns once the client is either not connected or in a LOST state, or
    raises ``AssertionError`` after ``timeout`` seconds. Used by the negative
    tests because ``client.start()`` can return before an authentication
    rejection is processed by the connection loop.
    """
    deadline = time.monotonic() + timeout
    done = client.handler.event_object()

    def _on_state(state):
        if state != KazooState.CONNECTED or not client.connected:
            done.set()

    client.add_listener(_on_state)
    try:
        while True:
            if not client.connected or client.state == KazooState.LOST:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            done.clear()
            if not client.connected or client.state == KazooState.LOST:
                return
            done.wait(remaining)
    finally:
        client.remove_listener(_on_state)
    raise AssertionError(
        f"client did not become unusable within {timeout}s "
        f"(connected={client.connected}, state={client.state})"
    )


def assert_auth_rejected(
    client,
    start_exceptions=None,
    op_exceptions=(AuthFailedError, ConnectionClosedError, ConnectionLoss),
    timeout=5,
):
    """Assert that ``client`` is rejected by the server and always close it.

    Rejection may surface synchronously from ``client.start()`` or
    asynchronously after ``start()`` returns (once the connection loop finishes
    processing the handshake or SASL failure).
    """
    if start_exceptions is None:
        start_exceptions = (
            AuthFailedError,
            SessionClosedRequireSaslError,
            client.handler.timeout_exception,
        )
    try:
        try:
            client.start(timeout=timeout)
        except start_exceptions:
            return
        _wait_until_unusable(client)
        with pytest.raises(op_exceptions):
            client.get("/")
    finally:
        testing_common._close_client(client)


class TestDigestAuthentication:
    """Positive/negative coverage for the digest flavor."""

    @pytest.mark.zk_auth("digest")
    def test_valid_credentials_authenticate(self, zksuperadmin_client):
        zksuperadmin_client.create("/digest-valid", b"data")
        data, _ = zksuperadmin_client.get("/digest-valid")
        assert data == b"data"

    @pytest.mark.zk_auth("digest")
    def test_superadmin_bypasses_acl(self, zkclient, zksuperadmin_client):
        acl = make_digest_acl("owner", "owner_secret", all=True)
        zksuperadmin_client.create("/digest-protected", b"secret", acl=(acl,))
        with pytest.raises(NoAuthError):
            zkclient.get("/digest-protected")
        data, _ = zksuperadmin_client.get("/digest-protected")
        assert data == b"secret"

    @pytest.mark.zk_auth("digest")
    def test_invalid_credentials_rejected(self, zkensemble, zkchroot):
        # Digest credentials are validated lazily on ACL checks: a client with
        # wrong credentials connects, but cannot access a node protected by a
        # digest ACL it does not satisfy.
        acl = make_digest_acl("owner", "owner_secret", all=True)
        owner = zkensemble.get_client(
            auth_data=[("digest", "owner:owner_secret")]
        )
        bad = zkensemble.get_client(auth_data=[("digest", "bad:bad")])
        try:
            owner.start()
            bad.start()
            owner.ensure_path(zkchroot)
            path = f"{zkchroot}/digest-protected"
            owner.create(path, b"secret", acl=(acl,))
            # The owner (correct credentials) can read the protected node.
            data, _ = owner.get(path)
            assert data == b"secret"
            # The imposter (wrong credentials) is rejected on ACL check.
            with pytest.raises(NoAuthError):
                bad.get(path)
        finally:
            try:
                testing_common._close_client(owner)
            finally:
                testing_common._close_client(bad)


class TestTLSAuthentication:
    """Positive/negative coverage for the tls flavor."""

    @pytest.mark.zk_auth("tls")
    def test_valid_credentials_authenticate(self, zkensemble, zkchroot):
        client = zkensemble.get_client()  # implied use_ssl + client certs
        try:
            client.start()
            client.ensure_path(zkchroot)
            path = f"{zkchroot}/tls-valid"
            client.create(path, b"data")
            data, _ = client.get(path)
            assert data == b"data"
        finally:
            testing_common._close_client(client)

    @pytest.mark.zk_auth("tls")
    def test_invalid_certificate_rejected(self, zkensemble):
        # Connect over the TLS port without a client certificate: the server
        # requires mutual TLS (ssl.clientAuth=need) and must refuse the
        # handshake, so the session can never be established.
        client = zkensemble.get_client(
            use_ssl=True,
            certfile=None,
            keyfile=None,
            ca=None,
        )
        assert_auth_rejected(
            client,
            start_exceptions=(
                ConnectionLoss,
                client.handler.timeout_exception,
                ConnectionClosedError,
            ),
        )
