"""Shared helpers for unit tests."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from types import ModuleType, SimpleNamespace
from unittest.mock import patch


@contextmanager
def patch_module_time(
    module: ModuleType,
    *,
    monotonic: float | Iterable[float] | Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
) -> Iterator[None]:
    """Patch ``module.time`` only for the calling thread.

    Replaces the ``time`` attribute on *module* with a lightweight proxy whose
    ``monotonic`` and ``sleep`` delegate to the real ``time`` module on any
    background thread, avoiding global ``time`` mutation that can interfere
    with background workers or ``pytest-timeout``.
    """
    test_tid = threading.get_ident()
    real_time = time

    if monotonic is None:
        fake_monotonic = real_time.monotonic
    elif callable(monotonic):
        mon_fn = monotonic

        def fake_monotonic() -> float:
            if threading.get_ident() != test_tid:
                return real_time.monotonic()
            return mon_fn()

    elif isinstance(monotonic, (int, float)):
        fixed = float(monotonic)

        def fake_monotonic() -> float:
            if threading.get_ident() != test_tid:
                return real_time.monotonic()
            return fixed

    else:
        values = iter(monotonic)

        def fake_monotonic() -> float:
            if threading.get_ident() != test_tid:
                return real_time.monotonic()
            return next(values)

    if sleep is None:
        fake_sleep = real_time.sleep
    else:
        sleep_fn = sleep

        def fake_sleep(seconds: float) -> None:
            if threading.get_ident() != test_tid:
                real_time.sleep(seconds)
                return
            sleep_fn(seconds)

    proxy = SimpleNamespace(
        monotonic=fake_monotonic,
        sleep=fake_sleep,
        time=real_time.time,
        perf_counter=real_time.perf_counter,
        process_time=real_time.process_time,
    )
    with patch.object(module, "time", proxy):
        yield
