"""Tests for the persisted thread-health rows in ``orcha.core.thread_monitor``."""
from __future__ import annotations

import threading
import time
from datetime import datetime as dt
from datetime import timedelta as td

from orcha.core import thread_monitor
from orcha.core.database import session_maker


def _add_row(instance_id: str, thread_name: str, updated_at: dt) -> None:
    with session_maker.begin() as session:
        session.add(thread_monitor.ThreadHealthRecord(
            instance_id=instance_id, thread_name=thread_name, updated_at=updated_at,
        ))


def _instances() -> set[str]:
    return {row['instance_id'] for row in thread_monitor.get_health_snapshot()}


def test_first_heartbeat_marks_delayed_thread_running_before_first_tick():
    tick_called = threading.Event()
    managed = thread_monitor.ManagedThread(
        name='test-delayed-thread',
        tick=tick_called.set,
        interval=60,
        startup_delay=60,
        register=False,
        ensure_supervisor=False,
    )

    managed.start()
    try:
        deadline = time.monotonic() + 1
        while (
            managed.status().last_heartbeat is None
            and time.monotonic() < deadline
        ):
            time.sleep(0.01)

        status = managed.status()
        assert status.last_heartbeat is not None
        assert status.state == thread_monitor.ThreadState.running.value
        assert status.last_tick_at is None
        assert not tick_called.is_set()
    finally:
        managed.stop(timeout=1)


def test_heartbeat_does_not_clear_tick_error_state():
    tick_called = threading.Event()

    def fail_tick():
        tick_called.set()
        raise RuntimeError('expected test failure')

    managed = thread_monitor.ManagedThread(
        name='test-errored-thread',
        tick=fail_tick,
        interval=60,
        register=False,
        ensure_supervisor=False,
    )

    managed.start()
    try:
        assert tick_called.wait(timeout=1)
        deadline = time.monotonic() + 1
        while (
            managed.status().state != thread_monitor.ThreadState.errored.value
            and time.monotonic() < deadline
        ):
            time.sleep(0.01)

        assert managed.status().state == thread_monitor.ThreadState.errored.value
        managed.beat()
        assert managed.status().state == thread_monitor.ThreadState.errored.value
    finally:
        managed.stop(timeout=1)


def test_delete_instance_health_removes_only_the_requested_instance(clock):
    stale = clock() - td(minutes=11)
    _add_row('gone', 'a', stale)
    _add_row('gone', 'b', stale)
    _add_row('also_gone', 'a', stale)

    assert thread_monitor.delete_instance_health('gone', td(minutes=10)) == 2
    assert 'gone' not in _instances()
    assert 'also_gone' in _instances()


def test_delete_instance_health_keeps_a_recently_reported_instance(clock):
    _add_row('alive', 'a', clock() - td(minutes=1))

    assert thread_monitor.delete_instance_health('alive', td(minutes=10)) == 0
    assert 'alive' in _instances()
