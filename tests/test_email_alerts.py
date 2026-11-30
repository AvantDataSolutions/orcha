from __future__ import annotations

import pytest

from orcha.core import monitors
from orcha.utils import email, graph_api


@pytest.mark.parametrize(
    "application_name, subject, header",
    [
        (
            "acme_prod",
            "[acme_prod] Task failed",
            "Orcha Monitor Alert - acme_prod",
        ),
        ("", "Task failed", "Orcha Monitor Alert"),
        (None, "Task failed", "Orcha Monitor Alert"),
    ],
)
def test_email_alert_is_branded_with_application_name(
    monkeypatch, application_name, subject, header
):
    sent: list[dict] = []
    monkeypatch.setattr(
        monitors,
        "MONITOR_CONFIG",
        monitors.Config(mqueue_config=None, email_send_as="orcha@example.invalid"),
    )
    monkeypatch.setattr(monitors, "APPLICATION_NAME", application_name)
    monkeypatch.setattr(
        graph_api, "get_msal_token_app_only_login", lambda **_kwargs: "token"
    )
    monkeypatch.setattr(email, "send_email", lambda **kwargs: sent.append(kwargs))

    monitors.MicrosoftEmailAlert(
        to=["someone@example.invalid"], subject="Task failed"
    ).send_alert("message")

    assert sent[0]["subject"] == subject
    assert sent[0]["header"] == header
