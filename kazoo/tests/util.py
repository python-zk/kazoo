from __future__ import annotations

##############################################################################
#
# Copyright Zope Foundation and Contributors.
# All Rights Reserved.
#
# This software is subject to the provisions of the Zope Public License,
# Version 2.1 (ZPL).  A copy of the ZPL should accompany this distribution.
# THIS SOFTWARE IS PROVIDED "AS IS" AND ANY AND ALL EXPRESS OR IMPLIED
# WARRANTIES ARE DISCLAIMED, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF TITLE, MERCHANTABILITY, AGAINST INFRINGEMENT, AND FITNESS
# FOR A PARTICULAR PURPOSE.
#
##############################################################################
import time
from collections.abc import Callable
from typing import Any


class Wait:
    class TimeOutWaitingFor(Exception):
        "A test condition timed out"

    timeout = 9
    wait = 0.01

    def __init__(
        self,
        timeout: int | None = None,
        wait: float | None = None,
        exception: type[Exception] = TimeOutWaitingFor,
        getnow: Callable[[], Callable[[], float]] = (lambda: time.monotonic),
        getsleep: Callable[[], Callable[[float], None]] = (lambda: time.sleep),
    ):
        if timeout is not None:
            self.timeout = timeout

        if wait is not None:
            self.wait = wait

        self.exception = exception

        self.getnow = getnow
        self.getsleep = getsleep

    def __call__(
        self,
        func: Callable[[], Any],
        timeout: float | None = None,
        wait: float | None = None,
        message: str | None = None,
    ) -> None:
        if func():
            return

        now = self.getnow()
        sleep = self.getsleep()
        if timeout is None:
            timeout = self.timeout
        if wait is None:
            wait = self.wait
        wait = float(wait)

        deadline = now() + timeout
        while 1:
            sleep(wait)
            if func():
                return
            if now() > deadline:
                raise self.exception(message or func.__doc__ or func.__name__)


wait = Wait()
