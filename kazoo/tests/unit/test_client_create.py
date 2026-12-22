from __future__ import annotations

import pytest

from kazoo.client import KazooClient, _create_opcode
from kazoo.exceptions import UnimplementedError
from kazoo.protocol.serialization import (
    Create,
    Create2,
    CreateContainer,
    CreateTTL,
)
from kazoo.protocol.states import ZnodeStat
from kazoo.security import ACL, OPEN_ACL_UNSAFE, Id


class TestCreateOpcode:
    """Unit tests for _create_opcode helper."""

    def test_standard_create(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=False,
            sequence=False,
            include_data=False,
            container=False,
            ttl=0,
        )
        assert isinstance(op, Create)
        assert op.path == "/test"
        assert op.data == b"data"
        assert op.flags == 0

    def test_ephemeral_create(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=True,
            sequence=False,
            include_data=False,
            container=False,
            ttl=0,
        )
        assert isinstance(op, Create)
        assert op.flags == 1

    def test_sequence_create(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=False,
            sequence=True,
            include_data=False,
            container=False,
            ttl=0,
        )
        assert isinstance(op, Create)
        assert op.flags == 2

    def test_include_data_create2(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=False,
            sequence=False,
            include_data=True,
            container=False,
            ttl=0,
        )
        assert isinstance(op, Create2)
        assert op.flags == 0

    def test_container_create(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=False,
            sequence=False,
            include_data=False,
            container=True,
            ttl=0,
        )
        assert isinstance(op, CreateContainer)
        assert op.path == "/test"
        assert op.data == b"data"
        assert op.flags == 4

    def test_ttl_create(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=False,
            sequence=False,
            include_data=False,
            container=False,
            ttl=5000,
        )
        assert isinstance(op, CreateTTL)
        assert op.path == "/test"
        assert op.data == b"data"
        assert op.flags == 5
        assert op.ttl == 5000

    def test_ttl_sequence_create(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=False,
            sequence=True,
            include_data=False,
            container=False,
            ttl=5000,
        )
        assert isinstance(op, CreateTTL)
        assert op.flags == 6
        assert op.ttl == 5000

    def test_chroot_prefixing(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            "/chroot",
            ephemeral=False,
            sequence=False,
            include_data=False,
            container=True,
            ttl=0,
        )
        assert op.path == "/chroot/test"

    def test_default_acl_applied_when_none(self) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            None,
            None,
            ephemeral=False,
            sequence=False,
            include_data=False,
            container=False,
            ttl=0,
        )
        assert op.acl == OPEN_ACL_UNSAFE

    def test_invalid_path_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'path'"):
            _create_opcode(
                123,  # type: ignore[arg-type]
                b"data",
                OPEN_ACL_UNSAFE,
                None,
                False,
                False,
                False,
                False,
                0,
            )

    def test_invalid_acl_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'acl'"):
            _create_opcode(
                "/test",
                b"data",
                OPEN_ACL_UNSAFE[0],  # type: ignore[arg-type]
                None,
                False,
                False,
                False,
                False,
                0,
            )

    def test_invalid_value_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'value'"):
            _create_opcode(
                "/test",
                "not_bytes",  # type: ignore[arg-type]
                OPEN_ACL_UNSAFE,
                None,
                False,
                False,
                False,
                False,
                0,
            )

    def test_invalid_ephemeral_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'ephemeral'"):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                "yes",  # type: ignore[arg-type]
                False,
                False,
                False,
                0,
            )

    def test_invalid_sequence_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'sequence'"):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                False,
                "yes",  # type: ignore[arg-type]
                False,
                False,
                0,
            )

    def test_invalid_include_data_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'include_data'"):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                False,
                False,
                "yes",  # type: ignore[arg-type]
                False,
                0,
            )

    def test_invalid_container_type(self) -> None:
        with pytest.raises(TypeError, match="Invalid type for 'container'"):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                False,
                False,
                False,
                "yes",  # type: ignore[arg-type]
                0,
            )

    def test_invalid_ttl_type_and_value(self) -> None:
        for bad_ttl in (-1, "1000", True, False):
            with pytest.raises(TypeError, match="Invalid 'ttl'"):
                _create_opcode(
                    "/test",
                    b"",
                    OPEN_ACL_UNSAFE,
                    None,
                    False,
                    False,
                    False,
                    False,
                    bad_ttl,  # type: ignore[arg-type]
                )

    @pytest.mark.parametrize(
        (
            "ephemeral",
            "sequence",
            "include_data",
            "container",
            "ttl",
            "expected_cls",
            "expected_flags",
        ),
        [
            (False, False, False, False, 0, Create, 0),
            (False, False, True, False, 0, Create2, 0),
            (True, False, False, False, 0, Create, 1),
            (True, False, True, False, 0, Create2, 1),
            (False, True, False, False, 0, Create, 2),
            (False, True, True, False, 0, Create2, 2),
            (True, True, False, False, 0, Create, 3),
            (True, True, True, False, 0, Create2, 3),
            (False, False, False, True, 0, CreateContainer, 4),
            (False, False, True, True, 0, CreateContainer, 4),
            (False, False, False, False, 5000, CreateTTL, 5),
            (False, False, True, False, 5000, CreateTTL, 5),
            (False, True, False, False, 5000, CreateTTL, 6),
            (False, True, True, False, 5000, CreateTTL, 6),
        ],
    )
    def test_create_opcode_mode_matrix(
        self,
        ephemeral: bool,
        sequence: bool,
        include_data: bool,
        container: bool,
        ttl: int,
        expected_cls: type[Create | Create2 | CreateContainer | CreateTTL],
        expected_flags: int,
    ) -> None:
        op = _create_opcode(
            "/test",
            b"data",
            OPEN_ACL_UNSAFE,
            None,
            ephemeral=ephemeral,
            sequence=sequence,
            include_data=include_data,
            container=container,
            ttl=ttl,
        )
        assert type(op) is expected_cls
        assert op.flags == expected_flags
        if isinstance(op, CreateTTL):
            assert op.ttl == ttl

    def test_container_conflicts(self) -> None:
        with pytest.raises(
            TypeError, match="container & ephemeral/sequence/ttl"
        ):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                ephemeral=True,
                sequence=False,
                include_data=False,
                container=True,
                ttl=0,
            )
        with pytest.raises(
            TypeError, match="container & ephemeral/sequence/ttl"
        ):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                ephemeral=False,
                sequence=True,
                include_data=False,
                container=True,
                ttl=0,
            )
        with pytest.raises(
            TypeError, match="container & ephemeral/sequence/ttl"
        ):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                ephemeral=False,
                sequence=False,
                include_data=False,
                container=True,
                ttl=1000,
            )

    def test_ttl_ephemeral_conflict(self) -> None:
        with pytest.raises(TypeError, match="ephemeral & ttl"):
            _create_opcode(
                "/test",
                b"",
                OPEN_ACL_UNSAFE,
                None,
                ephemeral=True,
                sequence=False,
                include_data=False,
                container=False,
                ttl=1000,
            )


class TestClientCreateAsync:
    """Unit tests for client create/create_async validation."""

    def test_makepath_type_check(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")
        with pytest.raises(TypeError, match="Invalid type for 'makepath'"):
            client.create_async("/test", makepath="yes")  # type: ignore[arg-type]

    def test_default_acl_in_create_async(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")
        custom_acl = [ACL(31, Id("world", "anyone"))]
        client.default_acl = custom_acl

        # Intercept _call to verify opcode acl
        called_op = []

        def mock_call(op, async_result):  # type: ignore[no-untyped-def]
            called_op.append(op)
            return True

        client._call = mock_call  # type: ignore[method-assign]
        client.create_async("/test")
        assert len(called_op) == 1
        assert called_op[0].acl == custom_acl

    def test_bool_ttl_rejected_in_create_async(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")
        with pytest.raises(TypeError, match="Invalid 'ttl'"):
            client.create_async("/test", ttl=True)
        with pytest.raises(TypeError, match="Invalid 'ttl'"):
            client.create_async("/test", ttl=False)

    @pytest.mark.parametrize(
        ("ephemeral", "sequence", "container", "ttl"),
        [
            (False, False, False, 0),
            (True, False, False, 0),
            (False, True, False, 0),
            (True, True, False, 0),
            (False, False, True, 0),
            (False, False, False, 5000),
            (False, True, False, 5000),
        ],
    )
    @pytest.mark.parametrize("include_data", [False, True])
    def test_create_return_shape_driven_by_include_data(
        self,
        ephemeral: bool,
        sequence: bool,
        container: bool,
        ttl: int,
        include_data: bool,
    ) -> None:
        client = KazooClient(hosts="127.0.0.1:2181/app")
        stat = ZnodeStat(1, 2, 3, 4, 0, 0, 0, 0, 4, 0, 1)
        sent_ops: list[object] = []

        def mock_call(op, async_result):  # type: ignore[no-untyped-def]
            sent_ops.append(op)
            if op.type == Create.type:
                async_result.set("/app/node")
            else:
                async_result.set(("/app/node", stat))
            return True

        client._call = mock_call  # type: ignore[method-assign]
        result = client.create(
            "/node",
            b"data",
            ephemeral=ephemeral,
            sequence=sequence,
            include_data=include_data,
            container=container,
            ttl=ttl,
        )
        assert len(sent_ops) == 1
        if container:
            assert isinstance(sent_ops[0], CreateContainer)
        elif ttl:
            assert isinstance(sent_ops[0], CreateTTL)
        elif include_data:
            assert isinstance(sent_ops[0], Create2)
        else:
            assert isinstance(sent_ops[0], Create)

        if include_data:
            assert result == ("/node", stat)
        else:
            assert result == "/node"
            assert isinstance(result, str)

    def test_transaction_create_include_data_strips_stat_when_false(
        self,
    ) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")
        stat = ZnodeStat(1, 2, 3, 4, 0, 0, 0, 0, 4, 0, 1)

        def mock_call(_op, async_result):  # type: ignore[no-untyped-def]
            async_result.set(
                [
                    ("/cnt", stat),
                    ("/cnt_stat", stat),
                    ("/ttl", stat),
                    ("/ttl_stat", stat),
                ]
            )
            return True

        client._call = mock_call  # type: ignore[method-assign]
        tx = client.transaction()
        tx.create("/cnt", b"data", container=True)
        tx.create("/cnt_stat", b"data", container=True, include_data=True)
        tx.create("/ttl", b"data", ttl=1000)
        tx.create("/ttl_stat", b"data", ttl=1000, include_data=True)
        assert tx.commit() == [
            "/cnt",
            ("/cnt_stat", stat),
            "/ttl",
            ("/ttl_stat", stat),
        ]


class TestClientCreateErrorHandling:
    """Unit tests verifying error handling when server lacks support for
    container or TTL.
    """

    def test_create_container_unimplemented_error(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")

        def mock_call(op, async_result):  # type: ignore[no-untyped-def]
            async_result.set_exception(UnimplementedError("unimplemented"))
            return True

        client._call = mock_call  # type: ignore[method-assign]

        with pytest.raises(UnimplementedError):
            client.create("/container_path", container=True)

    def test_create_ttl_unimplemented_error(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")

        def mock_call(op, async_result):  # type: ignore[no-untyped-def]
            async_result.set_exception(UnimplementedError("unimplemented"))
            return True

        client._call = mock_call  # type: ignore[method-assign]

        with pytest.raises(UnimplementedError):
            client.create("/ttl_path", ttl=1000)

    def test_transaction_container_unimplemented_error(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")

        def mock_call(op, async_result):  # type: ignore[no-untyped-def]
            async_result.set([UnimplementedError("unimplemented")])
            return True

        client._call = mock_call  # type: ignore[method-assign]

        t = client.transaction()
        t.create("/container_path", container=True)
        results = t.commit()
        assert len(results) == 1
        assert isinstance(results[0], UnimplementedError)

    def test_transaction_ttl_unimplemented_error(self) -> None:
        client = KazooClient(hosts="127.0.0.1:2181")

        def mock_call(op, async_result):  # type: ignore[no-untyped-def]
            async_result.set([UnimplementedError("unimplemented")])
            return True

        client._call = mock_call  # type: ignore[method-assign]

        t = client.transaction()
        t.create("/ttl_path", ttl=5000)
        results = t.commit()
        assert len(results) == 1
        assert isinstance(results[0], UnimplementedError)
