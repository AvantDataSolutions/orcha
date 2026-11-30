"""Tests for the persisted thread-health rows in ``orcha.core.thread_monitor``."""
from __future__ import annotations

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
