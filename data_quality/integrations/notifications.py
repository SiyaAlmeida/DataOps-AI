"""Optional webhook and SMTP notifications without embedded credentials."""

import json
import logging
import os
import smtplib
from email.message import EmailMessage
from typing import Any
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)


def notify(event: dict[str, Any]) -> None:
    """Send an enabled notification; surface delivery errors to the caller."""
    body = json.dumps(event, default=str).encode("utf-8")
    webhook = os.getenv("QUALITY_WEBHOOK_URL")
    smtp_host = os.getenv("QUALITY_SMTP_HOST")
    if webhook:
        request = Request(
            webhook,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(
            request, timeout=int(os.getenv("QUALITY_NOTIFY_TIMEOUT_SECONDS", "10"))
        ) as response:
            if response.status >= 400:
                raise RuntimeError(f"Quality webhook returned HTTP {response.status}.")
        logger.info("Quality notification sent to configured webhook.")
    if smtp_host:
        _send_email(smtp_host, event)
    if not webhook and not smtp_host:
        logger.warning(
            "Quality alert requires attention but no notification channel is configured: %s",
            event.get("title", "DataOps quality alert"),
        )


def _send_email(host: str, event: dict[str, Any]) -> None:
    recipients = [
        value.strip()
        for value in os.getenv("QUALITY_SMTP_TO", "").split(",")
        if value.strip()
    ]
    sender = os.getenv("QUALITY_SMTP_FROM")
    if not recipients or not sender:
        raise ValueError(
            "QUALITY_SMTP_TO and QUALITY_SMTP_FROM are required when SMTP is enabled."
        )
    message = EmailMessage()
    message["Subject"] = str(event.get("title", "DataOps quality alert"))
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message.set_content(json.dumps(event, indent=2, default=str))
    port = int(os.getenv("QUALITY_SMTP_PORT", "587"))
    with smtplib.SMTP(
        host, port, timeout=int(os.getenv("QUALITY_NOTIFY_TIMEOUT_SECONDS", "10"))
    ) as client:
        if os.getenv("QUALITY_SMTP_STARTTLS", "true").lower() in {"1", "true", "yes"}:
            client.starttls()
        username = os.getenv("QUALITY_SMTP_USER")
        password = os.getenv("QUALITY_SMTP_PASSWORD")
        if username:
            if not password:
                raise ValueError(
                    "QUALITY_SMTP_PASSWORD is required when QUALITY_SMTP_USER is set."
                )
            client.login(username, password)
        client.send_message(message)
    logger.info("Quality notification sent via configured SMTP.")
