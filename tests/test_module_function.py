"""
Tests for the ``module_function`` retry decorator in ``orcha.core.module_base``.
They need no database and no initialised orcha.
"""
from __future__ import annotations

from dataclasses import dataclass

import pytest

from orcha.core import module_base
from orcha.core.module_base import ModuleBase, ModuleConfig, module_function


@dataclass
class _Flaky(ModuleBase):
    """A module whose first ``failures`` calls raise."""
    failures: int = 0
    calls: int = 0

    @module_function
    def run(self, **kwargs):
        self.calls += 1
        if self.calls <= self.failures:
            raise ValueError(f"boom {self.calls}")
        return kwargs


@pytest.fixture
def sleeps(monkeypatch) -> list[float]:
    recorded: list[float] = []
    monkeypatch.setattr(module_base.time, "sleep", recorded.append)
    return recorded


def test_gives_up_after_max_retries_and_reports_the_attempts_made(sleeps):
    module = _Flaky(module_idk="flaky", description="", failures=99)

    with pytest.raises(Exception) as exc_info:
        module.run(module_config=ModuleConfig(max_retries=2, retry_interval=7))

    assert module.calls == 3  # the first try and two retries
    assert sleeps == [7, 7]
    assert str(exc_info.value) == "Exception (ValueError) in flaky module: boom 3 (total attempts: 3)"
    assert isinstance(exc_info.value.__cause__, ValueError)


def test_retries_then_succeeds_without_passing_module_config_on(sleeps):
    module = _Flaky(module_idk="flaky", description="", failures=1)

    result = module.run(x=1, module_config=ModuleConfig(max_retries=1, retry_interval=0))

    # The function got its own kwargs only: decorated functions hand them on
    # (a sink's save passes them to pandas to_sql), so module_config must not leak.
    assert result == {"x": 1}
    assert module.calls == 2
    assert sleeps == [0]


def test_rejects_a_module_config_of_the_wrong_type(sleeps):
    module = _Flaky(module_idk="flaky", description="")

    with pytest.raises(TypeError, match="module_config must be of type ModuleConfig, not dict"):
        module.run(module_config={"max_retries": 0})

    assert module.calls == 0
