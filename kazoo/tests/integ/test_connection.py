import os
import socket
import ssl
import struct
import threading
import time
import uuid
from collections import namedtuple
from unittest.mock import patch

import pytest

from kazoo.exceptions import ConnectionLoss
from kazoo.protocol.connection import _CONNECTION_DROP
from kazoo.protocol.serialization import (
    Connect,
    int_struct,
    write_string,
)
from kazoo.protocol.states import KazooState
from kazoo.testing.common import _close_client
from kazoo.tests.util import wait


class Delete(namedtuple("Delete", "path version")):
    type = 2

    def serialize(self):
        b = bytearray()
        b.extend(write_string(self.path))
        b.extend(int_struct.pack(self.version))
        return b

    @classmethod
    def deserialize(cls, bytes, offset):
        raise ValueError("oh my")


class TestConnectionHandler:
    def test_bad_deserialization(self, zkclient):
        async_object = zkclient.handler.async_result()
        zkclient._queue.append((Delete(zkclient.chroot, -1), async_object))
        zkclient._connection._write_sock.send(b"\0")

        with pytest.raises(ValueError):
            async_object.get()

    def test_with_bad_sessionid(self, zkensemble):
        ev = threading.Event()

        def expired(state):
            if state == KazooState.CONNECTED:
                ev.set()

        password = os.urandom(16)
        client = zkensemble.get_client(client_id=(82838284824, password))
        client.add_listener(expired)
        try:
            client.start()
            ev.wait(15)
            assert ev.is_set()
        finally:
            _close_client(client)

    def test_connection_read_timeout(self, zkclient):
        ev = threading.Event()
        path = "/" + uuid.uuid4().hex
        handler = zkclient.handler
        _select = handler.select
        _socket = zkclient._connection._socket

        def delayed_select(*args, **kwargs):
            result = _select(*args, **kwargs)
            if len(args[0]) == 1 and _socket in args[0]:
                # for any socket read, simulate a timeout
                return [], [], []
            return result

        def back(state):
            if state == KazooState.CONNECTED:
                ev.set()

        zkclient.add_listener(back)
        zkclient.create(path, b"1")
        try:
            handler.select = delayed_select
            with pytest.raises(ConnectionLoss):
                zkclient.get(path)
        finally:
            handler.select = _select
        # the client reconnects automatically
        ev.wait(5)
        assert ev.is_set()
        assert zkclient.get(path)[0] == b"1"

    def test_connection_write_timeout(self, zkclient):
        ev = threading.Event()
        path = "/" + uuid.uuid4().hex
        handler = zkclient.handler
        _select = handler.select
        _socket = zkclient._connection._socket

        def delayed_select(*args, **kwargs):
            result = _select(*args, **kwargs)
            if _socket in args[1]:
                # for any socket write, simulate a timeout
                return [], [], []
            return result

        def back(state):
            if state == KazooState.CONNECTED:
                ev.set()

        zkclient.add_listener(back)

        try:
            handler.select = delayed_select
            with pytest.raises(ConnectionLoss):
                zkclient.create(path)
        finally:
            handler.select = _select
        # the client reconnects automatically
        ev.wait(5)
        assert ev.is_set()
        assert zkclient.exists(path) is None

    def test_connection_deserialize_fail(self, zkclient):
        ev = threading.Event()
        path = "/" + uuid.uuid4().hex
        handler = zkclient.handler
        _select = handler.select
        _socket = zkclient._connection._socket

        def delayed_select(*args, **kwargs):
            result = _select(*args, **kwargs)
            if _socket in args[1]:
                # for any socket write, simulate a timeout
                return [], [], []
            return result

        def back(state):
            if state == KazooState.CONNECTED:
                ev.set()

        zkclient.add_listener(back)

        deserialize_ev = threading.Event()

        def bad_deserialize(_bytes, offset):
            deserialize_ev.set()
            raise struct.error()

        # force the connection to die but, on reconnect, cause the
        # server response to be non-deserializable. ensure that the client
        # continues to retry. This partially reproduces a rare bug seen
        # in production.

        with patch.object(Connect, "deserialize") as mock_deserialize:
            mock_deserialize.side_effect = bad_deserialize
            try:
                handler.select = delayed_select
                with pytest.raises(ConnectionLoss):
                    zkclient.create(path)
            finally:
                handler.select = _select
            # the client reconnects automatically but the first attempt will
            # hit a deserialize failure. wait for that.
            deserialize_ev.wait(5)
            assert deserialize_ev.is_set()

        # this time should succeed
        ev.wait(5)
        assert ev.is_set()
        assert zkclient.exists(path) is None

    def test_connection_close(self, zkclient):
        with pytest.raises(Exception):
            zkclient.close()
        zkclient.stop()
        zkclient.close()

        # should be able to restart
        zkclient.start()

    def test_connection_sock(self, zkclient):
        read_sock = zkclient._connection._read_sock
        write_sock = zkclient._connection._write_sock

        assert read_sock is not None
        assert write_sock is not None

        # stop client and socket should not yet be closed
        zkclient.stop()
        assert read_sock is not None
        assert write_sock is not None

        read_sock.getsockname()
        write_sock.getsockname()

        # close client, and sockets should be closed
        zkclient.close()

        assert read_sock.fileno() == -1
        assert write_sock.fileno() == -1

        # start client back up. should get a new, valid socket
        zkclient.start()
        read_sock = zkclient._connection._read_sock
        write_sock = zkclient._connection._write_sock

        assert read_sock is not None
        assert write_sock is not None
        read_sock.getsockname()
        write_sock.getsockname()

    def test_dirty_sock(self, zkclient):
        read_sock = zkclient._connection._read_sock
        write_sock = zkclient._connection._write_sock

        # add a stray byte to the socket and ensure that doesn't
        # blow up client. simulates case where some error leaves
        # a byte in the socket which doesn't correspond to the
        # request queue.
        write_sock.send(b"\0")

        # eventually this byte should disappear from socket
        wait(lambda: zkclient.handler.select([read_sock], [], [], 0)[0] == [])


class TestConnectionDrop:
    def test_connection_dropped(self, zkclient):
        ev = threading.Event()

        def back(state):
            if state == KazooState.CONNECTED:
                ev.set()

        # create a node with a large value and stop the ZK node
        path = "/" + uuid.uuid4().hex
        zkclient.create(path)
        zkclient.add_listener(back)
        result = zkclient.set_async(path, b"a" * 1000 * 1024)
        zkclient._call(_CONNECTION_DROP, None)

        with pytest.raises(ConnectionLoss):
            result.get()
        # we have a working connection to a new node
        ev.wait(30)
        assert ev.is_set()


def _wait_for_read_only(
    host: str,
    port: int,
    ssl_context=None,
    timeout: float = 30.0,
) -> None:
    """Poll the ``isro`` four-letter word until the server reports ``ro``."""
    deadline = time.monotonic() + timeout
    last_response = b""
    while time.monotonic() < deadline:
        try:
            raw_sock = socket.create_connection((host, port), timeout=2.0)
            try:
                sock = (
                    ssl_context.wrap_socket(raw_sock, server_hostname=host)
                    if ssl_context is not None
                    else raw_sock
                )
            except BaseException:
                raw_sock.close()
                raise
            with sock:
                sock.settimeout(2.0)
                sock.sendall(b"isro")
                chunks = []
                while True:
                    chunk = sock.recv(64)
                    if not chunk:
                        break
                    chunks.append(chunk)
                last_response = b"".join(chunks).strip()
                if last_response == b"ro":
                    return
        except OSError:
            pass
        time.sleep(0.2)
    raise AssertionError(
        f"{host}:{port} did not enter read-only mode within {timeout}s "
        f"(last isro response: {last_response!r})"
    )


def _client_ssl_context(client):
    if not client.use_ssl:
        return None
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = client.check_hostname
    ctx.verify_mode = (
        ssl.CERT_REQUIRED if client.verify_certs else ssl.CERT_NONE
    )
    if client.verify_certs and not client.ca:
        ctx.load_default_certs(ssl.Purpose.SERVER_AUTH)
    if client.ca:
        ctx.load_verify_locations(client.ca)
    if client.certfile:
        ctx.load_cert_chain(
            certfile=client.certfile,
            keyfile=client.keyfile,
            password=client.keyfile_password,
        )
    return ctx


@pytest.mark.zk_features(require=["readonly"])
@pytest.mark.zk_version(">=3.4")
def test_read_only(zkensemble):
    """Test Read-Only mode connection behavior and operation constraints.

    Verifies:
    1. Healthy ensemble accepts connections in standard CONNECTED state.
    2. Partitioned ensemble (quorum lost) rejects `read_only=False` clients.
       When a Read-Only server receives a Connect request with
       `read_only=False`, it immediately closes the socket. The client
       connection retry loop fails to establish a read-write session,
       raising `KazooTimeoutError`.
    3. Partitioned ensemble accepts `read_only=True` clients in
       `CONNECTED_RO` state using node-local sessions.
    4. Read operations (e.g. `get_children`) succeed in `CONNECTED_RO` state.
    5. Write operations (e.g. `create`) fail and raise
       `NotReadOnlyCallError`.
    """
    from kazoo.exceptions import NotReadOnlyCallError
    from kazoo.handlers.threading import KazooTimeoutError
    from kazoo.protocol.states import KeeperState

    # 1. Verify client connects normally when ensemble is healthy
    client = zkensemble.get_client(read_only=True)
    try:
        client.start()
        assert client.client_state == KeeperState.CONNECTED
    finally:
        _close_client(client)

    # 2. Stop 2 of 3 nodes to break quorum and force zoo1 into Read-Only mode
    stop_errors: list[BaseException] = []

    def _stop_member(member: str) -> None:
        try:
            zkensemble.stop(member)
        except BaseException as exc:
            stop_errors.append(exc)

    zk_stop_threads = [
        threading.Thread(target=_stop_member, args=("zoo2",), daemon=True),
        threading.Thread(target=_stop_member, args=("zoo3",), daemon=True),
    ]
    for thread in zk_stop_threads:
        thread.start()
    for thread in zk_stop_threads:
        thread.join(timeout=30.0)
        assert not thread.is_alive(), "ensemble stop thread timed out"
    assert stop_errors == []

    ro_client = zkensemble.get_client(
        hosts=f"{zkensemble.zk_ip}:{zkensemble.zk1_port}", read_only=True
    )
    rw_client = zkensemble.get_client(
        hosts=f"{zkensemble.zk_ip}:{zkensemble.zk1_port}", read_only=False
    )
    try:
        # Poll `isro` until zoo1's leader election rounds time out and
        # ReadOnlyZooKeeperServer starts answering read-only requests.
        _wait_for_read_only(
            zkensemble.zk_ip,
            zkensemble.zk1_port,
            ssl_context=_client_ssl_context(ro_client),
        )

        # 3. Negative test: connecting with read_only=False to a Read-Only
        # server fails. The server drops non-RO connect packets, causing
        # client.start() to time out.
        with pytest.raises(KazooTimeoutError):
            rw_client.start(timeout=5)

        # 4. Positive test: connecting with read_only=True succeeds in
        # CONNECTED_RO mode
        ro_client.start(timeout=15)
        assert ro_client.client_state == KeeperState.CONNECTED_RO

        # 5. Test read-only command succeeds
        assert isinstance(ro_client.get_children("/"), list)

        # 6. Test write command raises NotReadOnlyCallError
        with pytest.raises(NotReadOnlyCallError):
            ro_client.create("/fred")
    finally:
        cleanup_errors: list[Exception] = []
        for action in (
            lambda: _close_client(rw_client),
            lambda: _close_client(ro_client),
            zkensemble.restart_stopped,
        ):
            try:
                action()
            except Exception as exc:
                cleanup_errors.append(exc)
        if cleanup_errors:
            raise cleanup_errors[0]
