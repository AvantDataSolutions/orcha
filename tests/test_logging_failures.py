from __future__ import annotations

import logging

import pytest

from orcha.core import module_base
from orcha.core.tasks import FailedRunsMonitor
from orcha.utils import graph_api, mqueue
from orcha.utils.log import LogManager


def test_callback_failure_is_logged_and_prevents_ack(monkeypatch):
    calls: list[str] = []
    logged: list[dict] = []

    def failing_callback(_channel, _message):
        calls.append("failing")
        raise RuntimeError("alert delivery failed")

    def successful_callback(_channel, _message):
        calls.append("successful")

    monkeypatch.setattr(
        mqueue._consumer_log,
        "add_entry",
        lambda **entry: logged.append(entry),
    )
    monkeypatch.setattr(
        mqueue.Consumer,
        "ack_message",
        lambda _message_id: pytest.fail("failed messages must not be acknowledged"),
    )

    status = mqueue.Consumer._process_callbacks(
        [failing_callback, successful_callback],
        "message-1",
        "run_failed",
        object(),
    )

    assert calls == ["failing", "successful"]
    assert status == mqueue.Status.Ack.FAIL
    assert logged[0]["category"] == "callback_error"
    assert "RuntimeError: alert delivery failed" in logged[0]["json"]["traceback"]
    assert logged[0]["json"]["message_id"] == "message-1"


def test_successful_callbacks_are_acknowledged(monkeypatch):
    acknowledged: list[str] = []
    monkeypatch.setattr(
        mqueue.Consumer,
        "ack_message",
        lambda message_id: acknowledged.append(message_id) or mqueue.Status.Ack.SUCCESS,
    )

    status = mqueue.Consumer._process_callbacks(
        [lambda _channel, _message: None],
        "message-2",
        "run_failed",
        object(),
    )

    assert acknowledged == ["message-2"]
    assert status == mqueue.Status.Ack.SUCCESS


def test_monitor_registration_failure_is_not_silently_ignored(monkeypatch):
    logged: list[dict] = []
    monkeypatch.setattr(
        mqueue.Consumer,
        "register_consumer",
        lambda *_args, **_kwargs: mqueue.Status.RegisterConsumer.BROKER_PING_FAIL,
    )
    monkeypatch.setattr(
        mqueue.Consumer,
        "run",
        lambda: pytest.fail("consumer must not run after registration failure"),
    )
    monkeypatch.setattr(
        "orcha.core.monitors._monitor_log.add_entry",
        lambda **entry: logged.append(entry),
    )

    with pytest.raises(RuntimeError, match="broker_ping_failed"):
        FailedRunsMonitor(
            monitor_Name="failed-monitor",
            alert=lambda _message: None,
        )

    assert logged[0]["category"] == "monitor_registration_error"


def test_log_manager_emits_console_fallback_when_database_write_fails(
    monkeypatch, caplog
):
    class FailingSessionMaker:
        def begin(self):
            raise RuntimeError("database unavailable")

    monkeypatch.setattr(module_base.GLOBAL_MODULE_CONFIG, "log_to_console", False)
    monkeypatch.setattr("orcha.utils.log.session_maker", FailingSessionMaker())

    with caplog.at_level(logging.ERROR, logger="orcha.utils.log"):
        LogManager("test_source").add_entry(
            actor="test",
            category="error",
            text="credential missing",
            json={"field": "client_secret"},
        )

    assert "Failed to persist log entry" in caplog.text
    assert "source=test_source" in caplog.text
    assert "credential missing" in caplog.text


def test_app_only_token_reports_missing_credential_names():
    with pytest.raises(RuntimeError, match="client_id, client_secret"):
        graph_api.get_msal_token_app_only_login(
            client_id="",
            client_secret="",
            authority="https://login.example.invalid/tenant",
        )


def test_app_only_token_reports_msal_error(monkeypatch):
    class FakeApplication:
        def __init__(self, *_args, **_kwargs):
            pass

        def acquire_token_silent(self, *_args, **_kwargs):
            return None

        def acquire_token_for_client(self, *_args, **_kwargs):
            return {
                "error": "invalid_client",
                "error_description": "Client authentication failed.",
            }

    monkeypatch.setattr(
        graph_api.msal,
        "ConfidentialClientApplication",
        FakeApplication,
    )

    with pytest.raises(
        RuntimeError,
        match="invalid_client: Client authentication failed",
    ):
        graph_api.get_msal_token_app_only_login(
            client_id="client",
            client_secret="secret",
            authority="https://login.example.invalid/tenant",
        )
